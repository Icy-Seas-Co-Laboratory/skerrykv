import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

MODULE = Path(__file__).resolve().parents[1] / "scripts" / "summarize-remote-docker.py"
spec = importlib.util.spec_from_file_location("remote_docker_report", MODULE)
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


def native(rate, p99=4, store_limited=False):
    def status(offset):
        return {"storage": {"object_count": 12},
                "storage_io": {"data_sync_us": offset * 1000, "data_sync_calls": offset,
                               "journal_sync_us": offset * 2000, "journal_sync_calls": offset,
                               "witness_sync_us": offset * 500, "witness_sync_calls": offset,
                               "index_apply_us": offset * 4000, "index_persist_us": offset * 3000,
                               "index_persist_calls": offset},
                "io": {"write_batch_records": offset * 3},
                "writers": {"lanes": [{"queue_wait_seconds": offset * .03, "completed_items": offset * 3}]}}
    return {"benchmark": "http_capacity", "config": {"workload": "unique-put", "payload_bytes": 4096, "workers": 64},
            "summary": {"item_ops_per_second": rate, "successful_items": 100, "rejected_items": 0,
                        "unknown_items": 0, "store_limited": store_limited},
            "latency": {"request_ms": {"p50_ms": 1, "p95_ms": 3, "p99_ms": p99, "max_ms": 9}},
            "logical_counter_snapshots": {"before": {"status": status(2), "metrics": ""},
                                          "after": {"status": status(7), "metrics": ""}},
            "probes": {"ready": {"attempts": 10, "successes": 9, "failures": 1, "missing_storage": 0,
                                   "latency": {"p99_ms": 8, "max_ms": 10}}},
            "errors": []}


class RemoteDockerReportTests(unittest.TestCase):
    def test_report_retains_sources_groups_repeats_and_excludes_pilots(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "baseline-w64-r1.json").write_text(json.dumps(native(10)), encoding="utf-8")
            (root / "baseline-w64-r1.host.json").write_text(json.dumps({"case": {"name": "main-baseline-w64-r1", "variant": "baseline", "scope": "main", "repeat": 1}, "hostname": "lab", "image": "svc:local"}), encoding="utf-8")
            (root / "baseline-w64-r2.json").write_text(json.dumps(native(20)), encoding="utf-8")
            (root / "baseline-w64-r2.host.json").write_text(json.dumps({"case": {"name": "main-baseline-w64-r2", "variant": "baseline", "scope": "main", "repeat": 2}, "hostname": "lab"}), encoding="utf-8")
            (root / "python-pilot.json").write_text(json.dumps(native(999)), encoding="utf-8")
            (root / "environment.json").write_text('{"do_not_preserve":true}', encoding="utf-8")
            (root / "aux.json").write_text('{"image":"local"}', encoding="utf-8")
            python_pilot = native(999); python_pilot["benchmark"] = "remote_http"
            (root / "python-output.json").write_text(json.dumps(python_pilot), encoding="utf-8")
            (root / "bad.json").write_text('{truncated', encoding="utf-8")
            data = report.build_report(root)
            self.assertEqual(data["source_counts"]["native_http_capacity_reports"], 2)
            self.assertEqual(data["source_counts"]["pilot_reports_excluded_from_groups"], 2)
            self.assertEqual(data["source_counts"]["python_pilot_reports_diagnostic_only"], 1)
            self.assertEqual(data["source_counts"]["host_sidecars"], 2)
            self.assertIn("environment.json", data["raw_sources"])
            self.assertIn("python-pilot.json", data["raw_sources"])
            self.assertIn("python-output.json", data["raw_sources"])
            self.assertIn("bad.json", [x["source"] for x in data["input_errors"]])
            self.assertEqual({x["source"] for x in data["diagnostic_reports"]}, {"python-pilot.json", "python-output.json"})
            self.assertEqual(len(data["groups"]), 1)
            group = data["groups"][0]
            self.assertEqual(group["repeat_count"], 2)
            self.assertEqual(group["medians"]["item_ops_per_second"], 15)
            self.assertEqual(group["category"], "main-baseline-all5-worker-workloads")
            sample = data["samples"][0]
            self.assertEqual(sample["storage_metrics"]["data_sync_ms_per_call"], 1)
            self.assertEqual(sample["storage_metrics"]["index_apply_ms_per_publication"], 4)
            self.assertEqual(sample["storage_metrics"]["group_size_records_per_data_sync"], 3)
            self.assertEqual(sample["storage_metrics"]["writer_queue_wait_ms_per_completed_item"], 10)
            self.assertEqual(sample["probes"]["ready"]["failures"], 1)
            self.assertEqual(sample["probes"]["ready"]["p99_ms"], 8)

    def test_live_capped_and_fresh_classification_and_secret_scrub(self):
        cap = report.case_metadata(native(1), {"case": {"name": "live-capped-w8", "workload": "unique-put"}}, "x.json")
        fresh = report.case_metadata(native(1), {"case": {"name": "live-fresh-w8", "workload": "unique-put"}}, "y.json")
        self.assertEqual(report.category(cap), "capped-live-vs-fresh")
        self.assertEqual(report.category(fresh), "capped-live-vs-fresh")
        small = report.case_metadata(native(1), {"case": {"name":"live-existing-small-c4-r1"}}, "x.json")
        large = report.case_metadata(native(1), {"case": {"name":"live-existing-large-c4-r1"}}, "y.json")
        self.assertIsNone(small["payload_bytes"])
        self.assertEqual((small["variant"], large["variant"]), ("existing-small", "existing-large"))
        self.assertEqual(small["workers"], 4)
        self.assertIsNone(small["client_threads"])
        client_control = {**small, "name":"client-control-workers8", "scope":"main", "variant":"baseline", "client_threads":8}
        self.assertEqual(report.category(client_control), "client-thread-controls")
        ordinary = {**client_control, "name":"baseline-workers8"}
        self.assertEqual(report.category(ordinary), "main-baseline-all5-worker-workloads")
        blob = native(1); blob["environment"] = {"existing_fixture_preparation":{"objects":42,"payload_bytes":32768,"seconds":9}}
        prepared = report.summarize_sample(blob, small, "existing.json", {"case": {"name": small["name"]}})
        self.assertEqual(prepared["existing_fixture_preparation"]["objects"], 42)
        groups = [
            {"scope":"capped-live", "variant":"baseline", "workload":"unique-put", "payload_bytes":4096, "workers":8, "client_threads":None,
             "store_cap_mib":16, "seconds":5, "timeout_seconds":30, "applied_server_config_signature":"cfg", "limits_signature":"limits",
             "medians":{"item_ops_per_second":90}, "sources":["cap.json"]},
            {"scope":"capped-fresh", "variant":"baseline", "workload":"unique-put", "payload_bytes":4096, "workers":8, "client_threads":None,
             "store_cap_mib":16, "seconds":5, "timeout_seconds":30, "applied_server_config_signature":"cfg", "limits_signature":"limits",
             "medians":{"item_ops_per_second":100}, "sources":["fresh.json"]},
        ]
        pair = report.matched_live_rows(groups)[0]
        self.assertAlmostEqual(pair["change_percent"], -10)
        mismatch = [dict(groups[0]), dict(groups[1])]
        mismatch[1]["store_cap_mib"] = 8
        self.assertEqual(report.matched_live_rows(mismatch), [])
        mismatch = [dict(groups[0]), dict(groups[1])]
        mismatch[1]["applied_server_config_signature"] = "other"
        self.assertEqual(report.matched_live_rows(mismatch), [])
        safe = report.sanitize({"token": "secret", "nested": {"Authorization": "Bearer abc"}})
        self.assertEqual(safe["token"], "[REDACTED]")
        self.assertIn("[REDACTED]", safe["nested"]["Authorization"])

    def test_markdown_exposes_per_run_probe_and_outcome_columns(self):
        sample = report.summarize_sample(native(4, store_limited=True),
                                         {"name":"live-existing-small-c4-r1", "scope":"live-existing", "variant":"existing",
                                          "workload":"random-get", "payload_bytes":1024, "workers":None, "client_threads":4, "repeat":1},
                                         "read.json", {"hostname":"host"})
        sample["category"] = report.category(sample)
        data = {"input_directory":"raw", "source_counts":{"native_http_capacity_reports":1},
                "samples":[sample], "groups":[{**{k:sample[k] for k in ("name","scope","variant","workload","payload_bytes","workers","client_threads")},
                    "category":sample["category"], "repeat_count":1, "medians":{"item_ops_per_second":4,"request_p99_ms":4},
                    "outcomes":{"rejected_items":[0],"unknown_items":[0],"store_limited":[True],"error_count":[0]},"sources":["read.json"]}]}
        md = report.markdown(data)
        self.assertIn("live-existing-reads", md)
        self.assertIn("Probe failures / missing storage", md)
        self.assertIn("Store limited", md)

    def test_build_report_matches_only_identical_live_case_controls(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            toml_config = "[writes]\nwriter_lanes=1\n[resources]\nmax_requests=88\n[cache]\npayload_mib=0\n[reads]\nmax_concurrency=8\n[server]\nlisten='0.0.0.0:7788'\n[storage]\nroot='/private/store'\n"
            limits = {"server_workers":88, "max_store_mib":16}
            for name, scope, rate in (("cap.json", "capped-live", 90), ("fresh.json", "capped-fresh", 100)):
                blob = native(rate)
                blob["config"].update({"workload":"unique-put", "payload_bytes":4096, "workers":4,
                                       "batch_items":250, "read_percent":80, "warmup_seconds":1,
                                       "seconds":5, "timeout_seconds":30, "max_store_mib":16})
                (root / name).write_text(json.dumps(blob), encoding="utf-8")
                sidecar = {"case":{"name":name.removesuffix(".json"), "variant":"baseline", "scope":scope,
                                   "workload":"unique-put", "workers":4, "payload_bytes":4096,
                                   "batch_items":250, "read_percent":80, "warmup_seconds":1, "seconds":5,
                                   "timeout_seconds":30, "max_store_mib":16, "limits":limits}, "config":toml_config}
                (root / name.replace(".json", ".host.json")).write_text(json.dumps(sidecar), encoding="utf-8")
            data = report.build_report(root)
            self.assertEqual(len(data["matched_live_comparisons"]), 1)
            self.assertAlmostEqual(data["matched_live_comparisons"][0]["change_percent"], -10)
            signature = data["groups"][0]["applied_server_config_signature"]
            self.assertNotIn("/private/store", signature)
            self.assertNotIn("listen", signature)
            fresh_sidecar_path = root / "fresh.host.json"
            fresh_sidecar = json.loads(fresh_sidecar_path.read_text())
            fresh_sidecar["case"]["seconds"] = 6
            fresh_sidecar_path.write_text(json.dumps(fresh_sidecar), encoding="utf-8")
            data = report.build_report(root)
            self.assertEqual(data["matched_live_comparisons"], [])

    def test_full_index_category_and_conditioning_integrity_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "full-index-lanes4.json").write_text(json.dumps(native(25)), encoding="utf-8")
            (root / "write-conditioning.json").write_text(json.dumps(native(1)), encoding="utf-8")
            (root / "integrity-check-existing.json").write_text(json.dumps(native(1)), encoding="utf-8")
            data = report.build_report(root)
            self.assertEqual(len(data["samples"]), 1)
            self.assertEqual(data["samples"][0]["category"], "full-index-tuning")
            diagnostic_kinds = {x["diagnostic_kind"] for x in data["diagnostic_reports"]}
            self.assertEqual(diagnostic_kinds, {"preconditioning", "integrity-check"})
            self.assertEqual(data["source_counts"]["conditioning_diagnostics"], 1)
            self.assertEqual(data["source_counts"]["integrity_check_diagnostics"], 1)


if __name__ == "__main__": unittest.main()
