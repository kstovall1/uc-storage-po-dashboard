"""Offline regression checks for the generated dashboard. No workspace access is used."""

import json
from pathlib import Path
import re
import runpy
import subprocess
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


class DashboardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.build = runpy.run_path(str(ROOT / "build.py"), run_name="dashboard_build")
        cls.dashboard = cls.build["build_dashboard"]("system")
        cls.datasets = {item["name"]: item for item in cls.dashboard["datasets"]}
        cls.widgets = [
            item["widget"]
            for page in cls.dashboard["pages"]
            for item in page["layout"]
        ]

    def sql(self, name):
        return "".join(self.datasets[name]["queryLines"])

    def test_generated_dashboard_matches_committed_file(self):
        committed = json.loads(
            (ROOT / "dashboards" / "storage_po.lvdash.json").read_text(encoding="utf-8")
        )
        self.assertEqual(self.dashboard, committed)

    def test_sources_are_only_the_two_storage_system_tables(self):
        sources = {
            table
            for name in self.datasets
            for table in re.findall(r"\b(?:FROM|JOIN)\s+(system\.[\w.]+)", self.sql(name))
        }
        self.assertEqual(
            sources,
            {
                "system.storage.table_metrics_history",
                "system.storage.predictive_optimization_operations_history",
            },
        )
        self.assertEqual(set(self.build["TARGETS"]), {"system"})
        self.assertIsNone(self.build["TARGETS"]["system"]["profile"])
        self.assertIsNone(self.build["TARGETS"]["system"]["warehouse"])

    def test_query_parameters_match_declared_parameters(self):
        for name, dataset in self.datasets.items():
            with self.subTest(dataset=name):
                sql = self.sql(name)
                self.assertNotIn("{{", sql)
                markers = set(re.findall(r":([a-z][a-z0-9_]*)", sql))
                declared = {item["keyword"] for item in dataset.get("parameters", [])}
                self.assertEqual(markers, declared)

    def test_all_datasets_are_used(self):
        used = {
            item["query"]["datasetName"]
            for widget in self.widgets
            for item in widget.get("queries", [])
        }
        self.assertEqual(used, set(self.datasets))
        self.assertEqual(len(self.datasets), 15)

    def test_widget_names_are_unique(self):
        names = [widget["name"] for widget in self.widgets]
        self.assertEqual(len(names), len(set(names)))

    def test_widget_encodings_reference_query_fields(self):
        def field_names(value):
            if isinstance(value, dict):
                for key, child in value.items():
                    if key == "fieldName":
                        yield child
                    else:
                        yield from field_names(child)
            elif isinstance(value, list):
                for child in value:
                    yield from field_names(child)

        for widget in self.widgets:
            with self.subTest(widget=widget["name"]):
                fields = {
                    field["name"]
                    for query in widget.get("queries", [])
                    for field in query["query"].get("fields", [])
                }
                encodings = widget.get("spec", {}).get("encodings", {})
                self.assertLessEqual(set(field_names(encodings)), fields)

    def test_layouts_have_no_overlapping_widgets(self):
        for page in self.dashboard["pages"]:
            occupied = set()
            self.assertEqual(page["layoutVersion"], "GRID_V1")
            for item in page["layout"]:
                position = item["position"]
                cells = {
                    (x, y)
                    for x in range(position["x"], position["x"] + position["width"])
                    for y in range(position["y"], position["y"] + position["height"])
                }
                with self.subTest(page=page["name"], widget=item["widget"]["name"]):
                    self.assertFalse(occupied & cells)
                occupied.update(cells)

    def test_po_success_rate_handles_an_empty_window(self):
        self.assertIn(
            "try_divide(count_if(operation_status = 'SUCCESSFUL'), count(*))",
            self.sql("ds_po_summary"),
        )

    def test_queries_and_measures_do_not_divide_by_unguarded_counts(self):
        for name, dataset in self.datasets.items():
            with self.subTest(dataset=name):
                self.assertNotRegex(self.sql(name), r"/\s*count\(")
                for column in dataset.get("columns", []):
                    self.assertNotIn("/", column["expression"])
        for widget in self.widgets:
            for query in widget.get("queries", []):
                for field in query["query"].get("fields", []):
                    self.assertNotIn("/", field["expression"])

    def test_storage_ratio_uses_unrounded_bytes(self):
        dataset = self.datasets["ds_storage_cat"]
        self.assertIn("AS overhead_bytes", self.sql("ds_storage_cat"))
        self.assertIn("AS live_measured_bytes", self.sql("ds_storage_cat"))
        measures = {item["displayName"]: item["expression"] for item in dataset["columns"]}
        self.assertEqual(
            measures["Overhead vs live"],
            "try_divide(SUM(`overhead_bytes`), SUM(`live_measured_bytes`))",
        )

    def test_catalog_filtered_lists_limit_rows_per_catalog(self):
        for name, cap in (("ds_growth", 500), ("ds_unlabeled", 200)):
            with self.subTest(dataset=name):
                sql = self.sql(name)
                self.assertNotRegex(sql, r"\bLIMIT\b")
                self.assertIn("QUALIFY row_number() OVER (", sql)
                self.assertRegex(sql, r"PARTITION BY (?:t\.)?catalog_name")
                self.assertIn(f"<= {cap}", sql)

    def test_recommendation_lists_exclude_shallow_clones(self):
        for name in ("ds_review", "ds_unlabeled"):
            with self.subTest(dataset=name):
                self.assertRegex(
                    self.sql(name),
                    r"WHERE t\.table_dropped_time IS NULL"
                    r"(?: AND t\.total_bytes IS NOT NULL)? AND t\.table_id NOT IN",
                )

    def test_analyze_classification_uses_a_numeric_comparison(self):
        for name in ("ds_analyze_weekly", "ds_analyze_tables"):
            with self.subTest(dataset=name):
                sql = self.sql(name)
                self.assertIn(
                    "try_cast(operation_metrics['staleness_percentage_reduced'] AS DOUBLE) >= 100",
                    sql,
                )
                self.assertNotIn("['staleness_percentage_reduced'] = '100'", sql)

    def test_large_rewrites_include_tables_without_prior_clustering(self):
        sql = self.sql("ds_cluster_bursts")
        self.assertIn("FROM big b LEFT JOIN earlier e", sql)
        self.assertIn("WHERE coalesce(e.largest_earlier_day, 0) = 0 OR", sql)
        self.assertIn("try_divide(b.rewritten, e.largest_earlier_day)", sql)
        self.assertIn("rewritten >= 5 * 1e12", sql)
        self.assertIn("no earlier clustering in that window", self.build["po_notes_text"]())

    def test_vacuum_counter_keeps_fractional_tb(self):
        widget = next(item for item in self.widgets if item["name"] == "p1_po_vacuum")
        places = widget["spec"]["encodings"]["value"]["format"]["decimalPlaces"]["places"]
        self.assertEqual(places, 2)

    def test_undrop_guidance_does_not_claim_a_configurable_30_day_window(self):
        self.assertNotIn("up to 30 days", self.build["rules_text"]())
        self.assertIn("undropped for 7 days.", self.build["rules_text"]())

    def test_live_query_testing_requires_an_explicit_profile(self):
        with self.assertRaisesRegex(SystemExit, "Refusing to run queries"):
            self.build["run_param_tests"]("system")

    def test_live_test_flags_require_profile_and_warehouse(self):
        for flag in ("--test", "--test-params"):
            with self.subTest(flag=flag):
                result = subprocess.run(
                    [sys.executable, "-I", str(ROOT / "build.py"), flag],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("need --profile", result.stderr)

    def test_query_runner_uses_selected_profile_and_bound_parameters(self):
        target = self.build["TARGETS"]["system"]
        original = target.copy()
        response = SimpleNamespace(
            stdout=json.dumps(
                {"status": {"state": "SUCCEEDED"}, "manifest": {"total_row_count": 1}}
            ),
            stderr="",
        )
        try:
            target.update(profile="selected-profile", warehouse="selected-warehouse")
            with patch("subprocess.run", return_value=response) as cli, patch("builtins.print"):
                self.build["run_param_tests"]("system", only=["ds_analyze_tables"])
            cli.assert_called_once()
            command = cli.call_args.args[0]
            self.assertEqual(command[:4], ["databricks", "api", "post", "/api/2.0/sql/statements"])
            self.assertEqual(command[command.index("--profile") + 1], "selected-profile")
            body = json.loads(command[command.index("--json") + 1])
            self.assertEqual(body["warehouse_id"], "selected-warehouse")
            self.assertEqual(
                body["parameters"],
                [{"name": "analyze_min_tb", "value": "1", "type": "DOUBLE"}],
            )
            self.assertIn(":analyze_min_tb", body["statement"])
        finally:
            target.clear()
            target.update(original)


if __name__ == "__main__":
    unittest.main()
