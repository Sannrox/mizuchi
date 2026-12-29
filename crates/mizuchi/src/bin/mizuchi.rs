//! Process entry for Flight workers and the coordinator.
//!
//! Binds TCP only when `MIZUCHI_ALLOW_NETWORK` is set. With a lease
//! directory (`--lease-dir` or `MIZUCHI_LEASE_DIR`) the coordinator waits as
//! a standby until it holds the lease, then fences every assignment.

use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use mizuchi::{Batch, DirLeaseStore, Leadership, RecordBatch, RemoteCluster, serve_worker};

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let mut args = env::args().skip(1).collect::<Vec<_>>();
    if args.is_empty() {
        return Err("usage: mizuchi worker|coordinator [flags]".into());
    }
    let cmd = args.remove(0);
    match cmd.as_str() {
        "worker" => worker(&args),
        "coordinator" => coordinator(&args),
        other => Err(format!("unknown command {other}")),
    }
}

fn allow_network() -> bool {
    matches!(
        env::var("MIZUCHI_ALLOW_NETWORK")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes"
    )
}

fn spill_dir() -> Option<PathBuf> {
    env::var_os("MIZUCHI_SPILL").map(PathBuf::from)
}

fn worker(args: &[String]) -> Result<(), String> {
    let args = Flags::parse(args, &["--bind", "--lease-dir"])?;
    let bind = args
        .get("--bind")
        .or_else(|| env::var("MIZUCHI_BIND").ok())
        .unwrap_or_else(|| "0.0.0.0:8815".into());
    let addr: SocketAddr = bind.parse().map_err(|e| format!("bind: {e}"))?;
    // A worker that mounts the coordinators' lease directory checks every
    // fencing token against it (ADR 0016).
    let lease_dir = args
        .get("--lease-dir")
        .or_else(|| env::var("MIZUCHI_LEASE_DIR").ok())
        .map(PathBuf::from);
    serve_worker(addr, allow_network(), spill_dir(), lease_dir).map_err(|e| e.to_string())
}

fn coordinator(args: &[String]) -> Result<(), String> {
    let args = Flags::parse(args, &["--workers", "--lease-dir", "--holder", "--sql"])?;
    let ttl = lease_ttl(env::var("MIZUCHI_LEASE_TTL_MS").ok().as_deref())?;
    let workers = args
        .get("--workers")
        .or_else(|| env::var("MIZUCHI_WORKERS").ok())
        .ok_or_else(|| "coordinator needs --workers or MIZUCHI_WORKERS".to_string())?;
    let addrs = workers
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();
    let mut cluster =
        RemoteCluster::connect(addrs, allow_network(), spill_dir()).map_err(|e| e.to_string())?;
    let leadership = match args
        .get("--lease-dir")
        .or_else(|| env::var("MIZUCHI_LEASE_DIR").ok())
    {
        Some(dir) => {
            let leadership = Arc::new(lead(&dir, &args, ttl)?);
            cluster = cluster.with_leadership(leadership.clone());
            Some(leadership)
        }
        None => None,
    };
    // Renew in the background while this coordinator runs.
    let _alive = leadership
        .as_ref()
        .map(|leadership| leadership.keep_alive(ttl / 3));
    // Every exit from here on, error or panic included, hands the lease back
    // so a standby takes over at once instead of after the TTL. Declared
    // after the renewal guard, so it drops first: the release fences the
    // leadership, and renewal cannot take the lease back.
    let _release = ReleaseOnExit(leadership.clone());
    cluster.heartbeat();
    if cluster.live_workers() < 2 {
        return Err("need two live workers".into());
    }
    let schema = std::sync::Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![std::sync::Arc::new(Int64Array::from(vec![
            Some(1),
            Some(2),
            Some(3),
        ]))],
    )
    .map_err(|e| e.to_string())?;
    cluster
        .register(
            "t",
            schema,
            vec![Batch::from_arrow(batch).map_err(|e| e.to_string())?],
        )
        .map_err(|e| e.to_string())?;
    let sql = args
        .get("--sql")
        .unwrap_or_else(|| "SELECT SUM(a) AS s FROM t".into());
    let out = cluster.execute_sql(&sql).map_err(|e| e.to_string())?;
    println!("rows={}", out.iter().map(|b| b.num_rows()).sum::<usize>());
    if let Some(leadership) = leadership {
        leadership.release().map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Releases the coordinator lease when dropped. A second release, after the
/// success path already released and reported its error, does nothing.
struct ReleaseOnExit(Option<Arc<Leadership>>);

impl Drop for ReleaseOnExit {
    fn drop(&mut self) {
        if let Some(leadership) = &self.0 {
            let _ = leadership.release();
        }
    }
}

/// Smallest accepted lease TTL. Leader polling and renewal run every
/// `ttl / 3`, so a shorter TTL would make those loops spin.
const MIN_LEASE_TTL: Duration = Duration::from_millis(30);

/// Lease TTL from the raw `MIZUCHI_LEASE_TTL_MS` value: unset is 10 s; a value
/// that is not a millisecond count from `MIN_LEASE_TTL` to
/// `DirLeaseStore::MAX_TTL` (60 s) is an error.
fn lease_ttl(raw: Option<&str>) -> Result<Duration, String> {
    let Some(raw) = raw else {
        return Ok(Duration::from_secs(10));
    };
    let ttl = raw
        .trim()
        .parse::<u64>()
        .map(Duration::from_millis)
        .map_err(|e| format!("MIZUCHI_LEASE_TTL_MS={raw:?}: {e}"))?;
    if ttl < MIN_LEASE_TTL {
        return Err(format!(
            "MIZUCHI_LEASE_TTL_MS={raw:?}: must be at least {} ms",
            MIN_LEASE_TTL.as_millis()
        ));
    }
    if ttl > DirLeaseStore::MAX_TTL {
        return Err(format!(
            "MIZUCHI_LEASE_TTL_MS={raw:?}: must be at most {} ms",
            DirLeaseStore::MAX_TTL.as_millis()
        ));
    }
    Ok(ttl)
}

/// Waits as a standby until this coordinator holds the lease in `dir`.
fn lead(dir: &str, args: &Flags, ttl: Duration) -> Result<Leadership, String> {
    let holder = args
        .get("--holder")
        .or_else(|| env::var("MIZUCHI_HOLDER").ok())
        .or_else(|| env::var("HOSTNAME").ok())
        .unwrap_or_else(|| format!("coordinator-{}", process::id()));
    let store = DirLeaseStore::new(dir).map_err(|e| e.to_string())?;
    let leadership = Leadership::new(Box::new(store), holder, ttl);
    let token = leadership.lead(ttl / 3).map_err(|e| e.to_string())?;
    println!("leader token={token}");
    Ok(leadership)
}

/// `--name value` pairs of one command. Parsing fails closed: a flag outside
/// the command's `known` list, a flag without a value, or a stray argument is a
/// startup error, so `--lease-dir` can never be dropped silently (ADR 0016).
struct Flags(Vec<(String, String)>);

impl Flags {
    fn parse(args: &[String], known: &[&str]) -> Result<Self, String> {
        let mut pairs = Vec::new();
        let mut rest = args.iter();
        while let Some(name) = rest.next() {
            if !known.contains(&name.as_str()) {
                return Err(if name.starts_with("--") {
                    format!("unknown flag {name}")
                } else {
                    format!("unexpected argument {name}")
                });
            }
            match rest.next() {
                Some(value) if !value.starts_with("--") => {
                    pairs.push((name.clone(), value.clone()));
                }
                _ => return Err(format!("flag {name} needs a value")),
            }
        }
        Ok(Self(pairs))
    }

    fn get(&self, name: &str) -> Option<String> {
        self.0
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_ttl_defaults_parses_and_refuses_bad_values() {
        assert_eq!(lease_ttl(None), Ok(Duration::from_secs(10)));
        assert_eq!(lease_ttl(Some("60000")), Ok(DirLeaseStore::MAX_TTL));
        assert_eq!(lease_ttl(Some("30")), Ok(MIN_LEASE_TTL));
        for bad in ["", "abc", "-5", "1.5", "0", "2", "29", "60001"] {
            let err = lease_ttl(Some(bad)).unwrap_err();
            assert!(err.starts_with("MIZUCHI_LEASE_TTL_MS="), "{bad}: {err}");
        }
    }
}
