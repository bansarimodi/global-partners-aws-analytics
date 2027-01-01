"""Static integrity checks; data quality runs inside the Glue jobs."""
import ast
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

class TestProject(unittest.TestCase):
    def test_python_syntax(self):
        for path in [*ROOT.joinpath("glue_jobs").glob("*.py"),
                     *ROOT.joinpath("dashboard").glob("*.py"),
                     *ROOT.joinpath("scripts").glob("*.py")]:
            ast.parse(path.read_text(encoding="utf-8"), filename=str(path))

    def test_profile_reconciliation(self):
        profile = json.loads((ROOT / "docs/source_profile.json").read_text())
        raw, q = profile["raw"], profile["quality"]
        self.assertEqual(raw["order_items"]["rows"] - q["development_rows"]
                         - q["invalid_non_development_rows"], q["valid_order_items"])
        self.assertEqual(q["deduplicated_options"] - q["unmatched_or_excluded_options"],
                         q["matched_options"])
        self.assertAlmostEqual(q["guest_revenue"] + q["identified_customer_clv_total"],
                               q["revenue_assumption_recorded_line_total"], places=2)

    def test_failure_rule(self):
        rule = json.loads((ROOT / "infrastructure/eventbridge_rule.json").read_text())
        self.assertEqual(set(rule["detail"]["state"]), {"FAILED", "TIMEOUT", "STOPPED"})
        jobs = {p.stem for p in (ROOT / "glue_jobs").glob("*.py")}
        self.assertEqual(set(rule["detail"]["jobName"]), {j.replace("_", "-") for j in jobs})

    def test_workflow_order(self):
        config = json.loads((ROOT / "infrastructure/glue_workflow.json").read_text())
        self.assertEqual(config["max_concurrent_runs"], 1)
        self.assertEqual([t["starts"][0] for t in config["triggers"]],
                         ["gp-bronze-ingestion", "gp-silver-transformation", "gp-gold-analytics"])

if __name__ == "__main__":
    unittest.main()
