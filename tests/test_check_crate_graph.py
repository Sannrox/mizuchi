"""check-crate-graph.py on small real Cargo workspaces (needs cargo, no network)."""

import importlib.util
import os
import pathlib
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("check_crate_graph", ROOT / "scripts" / "check-crate-graph.py")
check_crate_graph = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_crate_graph)

GRAPH = """
layers = [["core"], ["plan", "io"], ["exec"]]
core-dependencies = ["arrow"]
"""
ALLOWED = {
    "core": '[dependencies]\narrow = "60"\n',
    "plan": '[dependencies]\ncore = { path = "../core" }\nsqlparser = "0.63"\n',
    "io": '[dependencies]\ncore = { path = "../core" }\nparquet = "60"\n',
    "exec": '[dependencies]\ncore = { path = "../core" }\nplan = { path = "../plan" }\nio = { path = "../io" }\n',
}


class CrateGraph(unittest.TestCase):
    def violations(self, graph: str = GRAPH, **changed: str) -> list[str]:
        """Check the allowed workspace with the manifests of some crates replaced."""
        tmp = tempfile.TemporaryDirectory(prefix=f"ccg{os.getpid()}-")
        self.addCleanup(tmp.cleanup)
        root = pathlib.Path(tmp.name, "workspace")
        crates = {**ALLOWED, **changed}
        root.mkdir()
        (root / "Cargo.toml").write_text(f'[workspace]\nresolver = "2"\nmembers = {list(crates)}\n')
        (root / "crate-graph.toml").write_text(graph)
        # `../arrow` is a package outside the workspace that carries an allowed name.
        for path, dependencies in {**crates, "../arrow": ""}.items():
            crate = root / path
            (crate / "src").mkdir(parents=True)
            (crate / "src" / "lib.rs").touch()
            package = f'[package]\nname = "{pathlib.Path(path).name}"\nedition = "2024"\n'
            (crate / "Cargo.toml").write_text(package + dependencies)
        return check_crate_graph.violations(root)

    def test_allows_lower_layers_and_free_external_dependencies_above_core(self):
        self.assertEqual(self.violations(), [])

    def test_refuses_an_edge_that_does_not_go_down(self):
        for crate, target in [("plan", "io"), ("plan", "exec"), ("core", "plan")]:
            with self.subTest(crate=crate, target=target):
                found = self.violations(**{crate: f'[dependencies]\n{target} = {{ path = "../{target}" }}\n'})
                self.assertEqual(found, [f"{crate} -> {target}: {target} is not in a lower layer"])

    def test_refuses_a_core_dependency_outside_the_allowlist_in_every_shipped_form(self):
        for form in [
            '[dependencies]\nparquet = "60"\n',
            '[dependencies]\nparquet = { version = "60", optional = true }\n',
            '[build-dependencies]\nparquet = "60"\n',
            '[target."cfg(unix)".dependencies]\nparquet = "60"\n',
        ]:
            with self.subTest(form=form):
                self.assertEqual(self.violations(core=form), ["core -> parquet: parquet is not in core-dependencies"])

    def test_a_rename_does_not_hide_the_package(self):
        self.assertEqual(
            self.violations(core='[dependencies]\narrow = { package = "parquet", version = "60" }\n'),
            ["core -> parquet (renamed to arrow): parquet is not in core-dependencies"],
        )
        self.assertEqual(
            self.violations(plan='[dependencies]\ncore = { package = "io", path = "../io" }\n'),
            ["plan -> io (renamed to core): io is not in a lower layer"],
        )

    def test_refuses_an_allowed_core_name_from_a_path_or_git(self):
        for source, shown in [
            ('path = "../../arrow"', "path"),
            ('git = "https://example.invalid/arrow"', "git+https://example.invalid/arrow"),
        ]:
            with self.subTest(source=source):
                self.assertEqual(
                    self.violations(core=f"[dependencies]\narrow = {{ {source} }}\n"),
                    [f"core -> arrow: arrow does not come from crates.io ({shown})"],
                )

    def test_ignores_dev_dependencies(self):
        self.assertEqual(self.violations(core='[dev-dependencies]\nparquet = "60"\nio = { path = "../io" }\n'), [])

    def test_the_graph_file_lists_every_workspace_crate_exactly_once(self):
        self.assertEqual(self.violations(extra=""), ["extra is a workspace crate without a layer"])
        self.assertEqual(
            self.violations(graph=GRAPH.replace('"io"', '"io", "gone"')),
            ["gone is listed but is not a workspace crate"],
        )
        self.assertEqual(
            self.violations(graph=GRAPH.replace('["exec"]', '["exec", "exec"]')),
            ["a crate is listed in more than one place"],
        )


if __name__ == "__main__":
    unittest.main()
