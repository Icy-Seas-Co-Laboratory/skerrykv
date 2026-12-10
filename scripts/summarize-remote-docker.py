#!/usr/bin/env python3
"""Summarize preserved native HTTP benchmark JSON and host sidecars.

This tool reports medians and measured deltas. It does not infer SLOs or
equivalence between the native harness and client implementations.
"""
from __future__ import annotations

import argparse
import json
import re
import tomllib
from pathlib import Path
from statistics import median

SECRET_KEYS = re.compile(r"token|authorization|password|secret|cookie|credential", re.I)


def sanitize(value):
    if isinstance(value, dict):
        return {k: ("[REDACTED]" if SECRET_KEYS.search(str(k)) else sanitize(v)) for k, v in value.items()}
    if isinstance(value, list): return [sanitize(v) for v in value]
    if isinstance(value, str):
        value = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._~+/-]+=*", r"\1[REDACTED]", value)
        value = re.sub(r"(?i)(https?://)[^/@\s]+:[^/@\s]+@", r"\1[REDACTED]@", value)
    return value


def load_json(path):
    with path.open(encoding="utf-8") as f: return json.load(f)


def find_sidecar(report_path: Path):
    candidates = [report_path.with_name(report_path.stem + ".host.json"), report_path.with_suffix(report_path.suffix + ".host.json")]
    for p in candidates:
        if p.exists():
            try: return p, load_json(p)
            except (OSError, json.JSONDecodeError): return p, {"_parse_error": True}
    return None, None


def pick(d, *keys, default=None):
    for key in keys:
        if isinstance(d, dict) and d.get(key) is not None: return d[key]
    return default


def case_metadata(report, sidecar, filename):
    config = report.get("config") or {}
    sidecar = sidecar or {}
    case = sidecar.get("case") or {}
    if isinstance(case, str): case = {"name": case}
    name = pick(case, "name", "case", default=Path(filename).stem)
    lower = str(name).lower()
    workload = pick(case, "workload", default=pick(config, "workload", default="unknown"))
    if isinstance(workload, dict): workload = next(iter(workload), "unknown")
    scope = pick(case, "scope", default=None)
    variant = pick(case, "variant", default=None)
    existing_size = "small" if "existing-small" in lower else ("large" if "existing-large" in lower else None)
    if "live-existing" in lower or existing_size:
        scope = "live-existing"
        variant = f"existing-{existing_size}" if existing_size else (variant or "existing")
    elif "capped" in lower:
        scope = scope or "live"
        variant = variant or "capped"
    elif "fresh" in lower:
        scope = scope or "live"
        variant = variant or "fresh"
    elif "checkpoint" in lower:
        scope = scope or "live"
        variant = variant or "checkpoint-stress"
    else:
        scope = scope or "main"
        if variant is None:
            variant = "baseline" if "baseline" in lower else ("tuned" if "tuned" in lower else "unspecified")
    worker_match = re.search(r"(?:^|[-_])w(\d+)(?:[-_]|$)", lower)
    case_worker_match = re.search(r"(?:^|[-_])c(\d+)(?:[-_]|$)", lower)
    repeat_match = re.search(r"(?:^|[-_])r(\d+)(?:[-_]|$)", lower)
    payload = pick(case, "payload_bytes", "payload", default=pick(config, "payload_bytes", default=None))
    if existing_size:
        payload = None
    if isinstance(payload, str):
        m = re.search(r"(\d+)", payload)
        payload = int(m.group(1)) if m else payload
    workers = pick(case, "workers", default=int(worker_match.group(1)) if worker_match else (int(case_worker_match.group(1)) if case_worker_match else pick(config, "workers", default=None)))
    threads = pick(case, "client_threads", "threads", default=sidecar.get("client_threads"))
    limits = sidecar.get("limits") or {}
    case_limits = case.get("limits") or {}
    store_cap = pick(case, "store_cap_mib", "max_store_mib", "write_cap_mib", "cap_mib",
                     default=pick(config, "max_store_mib", default=pick(sidecar, "store_cap_mib", "write_cap_mib", default=pick(limits, "store_cap_mib", "max_store_mib", "write_cap_mib", "cap_mib", default=pick(case_limits, "store_cap_mib", "max_store_mib", "write_cap_mib", "cap_mib")))))
    seconds = pick(case, "seconds", "duration_seconds", "measurement_seconds", default=pick(config, "seconds", default=pick(limits, "seconds", "duration_seconds")))
    timeout = pick(case, "timeout_seconds", "timeout", default=pick(config, "timeout_seconds", default=pick(limits, "timeout_seconds", "timeout")))
    server_config = report.get("server_config") or {}
    toml_config = pick(sidecar, "config_toml", "server_config_toml", "config")
    if not server_config and isinstance(toml_config, str):
        try: server_config = tomllib.loads(toml_config)
        except tomllib.TOMLDecodeError: server_config = {}
    relevant_config = {k: server_config.get(k) for k in ("writes", "resources", "streaming", "cache", "segments", "reads") if k in server_config} if isinstance(server_config, dict) else server_config
    relevant_config = sidecar.get("applied_server_config", pick(case, "applied_server_config", default=relevant_config))
    config_signature = json.dumps(sanitize(relevant_config), sort_keys=True, separators=(",", ":")) if relevant_config else None
    limits_signature = json.dumps(sanitize(case_limits or limits), sort_keys=True, separators=(",", ":")) if (case_limits or limits) else None
    batch_items = pick(case, "batch_items", default=pick(config, "batch_items"))
    read_percent = pick(case, "read_percent", default=pick(config, "read_percent"))
    warmup = pick(case, "warmup_seconds", "warmup", default=pick(config, "warmup_seconds"))
    return {"name": str(name), "scope": scope, "variant": variant, "workload": str(workload),
            "payload_bytes": payload, "workers": workers, "client_threads": threads,
            "repeat": pick(case, "repeat", "repetition", default=sidecar.get("repeat", int(repeat_match.group(1)) if repeat_match else None)),
            "store_cap_mib": store_cap, "seconds": seconds, "timeout_seconds": timeout,
            "applied_server_config_signature": config_signature,
            "limits_signature": limits_signature,
            "batch_items": batch_items, "read_percent": read_percent, "warmup_seconds": warmup,
            "dataset": f"existing-{existing_size}" if existing_size else None}


def status_snapshot(report, which):
    snaps = report.get("logical_counter_snapshots") or {}
    snap = snaps.get(which) or {}
    status = snap.get("status") or {}
    if isinstance(status, str):
        try: status = json.loads(status)
        except json.JSONDecodeError: return {}
    return status if isinstance(status, dict) else {}


def storage_metrics(report):
    before, after = status_snapshot(report, "before"), status_snapshot(report, "after")
    a = after.get("storage_io") or {}
    b = before.get("storage_io") or {}
    io_a, io_b = after.get("io") or {}, before.get("io") or {}
    names = ("data_sync_us", "data_sync_calls", "journal_sync_us", "journal_sync_calls",
             "witness_sync_us", "witness_sync_calls", "index_apply_us", "index_persist_us", "index_persist_calls")
    delta = {n: max(0, (a.get(n) or 0) - (b.get(n) or 0)) for n in names if n in a or n in b}
    result = {"deltas": delta}
    def avg(timer, calls):
        n, d = delta.get(timer), delta.get(calls)
        return (n / d / 1000) if n is not None and d else None
    result["data_sync_ms_per_call"] = avg("data_sync_us", "data_sync_calls")
    result["journal_sync_ms_per_call"] = avg("journal_sync_us", "journal_sync_calls")
    result["witness_sync_ms_per_call"] = avg("witness_sync_us", "witness_sync_calls")
    result["index_persist_ms_per_call"] = avg("index_persist_us", "index_persist_calls")
    result["index_apply_ms_per_publication"] = avg("index_apply_us", "index_persist_calls")
    records = max(0, (io_a.get("write_batch_records") or 0) - (io_b.get("write_batch_records") or 0))
    syncs = delta.get("data_sync_calls") or 0
    result["write_batch_records_delta"] = records
    result["data_sync_calls_delta"] = syncs
    result["group_size_records_per_data_sync"] = records / syncs if syncs else None
    wa, wb = after.get("writers") or {}, before.get("writers") or {}
    lanes_a, lanes_b = wa.get("lanes") or [], wb.get("lanes") or []
    qwait = sum(float(x.get("queue_wait_seconds") or 0) for x in lanes_a) - sum(float(x.get("queue_wait_seconds") or 0) for x in lanes_b)
    queued = sum(float(x.get("completed_items") or 0) for x in lanes_a) - sum(float(x.get("completed_items") or 0) for x in lanes_b)
    result["writer_queue_wait_ms_per_completed_item"] = qwait * 1000 / queued if queued > 0 else None
    result["writer_completed_items_delta"] = max(0, queued)
    return result


def outcome(report):
    s = report.get("summary") or {}
    return {"successful_items": pick(s, "successful_items", "successful_write_items", "successful_reads", default=0),
            "rejected_items": pick(s, "rejected_items", "rejected_writes", default=0),
            "unknown_items": pick(s, "unknown_items", "unknown_writes", default=0),
            "failed_read_items": pick(s, "failed_read_items", "failed_reads", default=0),
            "store_limited": s.get("store_limited"),
            "zero_success": (pick(s, "successful_items", "successful_write_items", "successful_reads", default=0) or 0) == 0,
            "error_count": len(report.get("errors") or []) + int(bool(s.get("failed_requests", 0)))}


def probe_metrics(report):
    result = {}
    for name, p in (report.get("probes") or {}).items():
        latency = p.get("latency") or p.get("latency_ms") or {}
        result[name] = {"attempts": p.get("attempts", 0), "successes": p.get("successes", p.get("ok", 0)),
                        "failures": p.get("failures", p.get("failed", 0)), "missing_storage": p.get("missing_storage", 0),
                        "p99_ms": latency.get("p99_ms"), "max_ms": latency.get("max_ms")}
    return result


def summarize_sample(report, meta, source, sidecar):
    s = report.get("summary") or {}
    latency = report.get("latency") or {}
    req = latency.get("request_ms") or latency.get("item_ack_ms") or {}
    host = sidecar or {}
    env = report.get("environment") or {}
    prep = pick(env, "existing_fixture_preparation", default=pick(sidecar or {}, "existing_fixture_preparation", default=None))
    return {**meta, "source": source, "host": host, "existing_fixture_preparation": sanitize(prep),
            "item_ops_per_second": pick(s, "item_ops_per_second", "successful_ops_per_second"),
            "write_ops_per_second": s.get("write_ops_per_second"), "read_ops_per_second": s.get("read_ops_per_second"),
            "request_p50_ms": req.get("p50_ms"), "request_p95_ms": req.get("p95_ms"), "request_p99_ms": req.get("p99_ms"),
            "request_max_ms": req.get("max_ms"), "outcome": outcome(report), "errors": sanitize(report.get("errors") or []), "storage_metrics": storage_metrics(report),
            "probes": probe_metrics(report)}


def grouping_key(row):
    return tuple(row.get(k) for k in ("scope", "variant", "workload", "payload_bytes", "workers", "client_threads",
                                      "store_cap_mib", "seconds", "timeout_seconds", "applied_server_config_signature",
                                      "limits_signature", "batch_items", "read_percent", "warmup_seconds"))


def median_groups(rows):
    groups = {}
    for row in rows: groups.setdefault(grouping_key(row), []).append(row)
    result = []
    metrics = ("item_ops_per_second", "write_ops_per_second", "read_ops_per_second", "request_p50_ms", "request_p95_ms", "request_p99_ms", "request_max_ms")
    for key, members in sorted(groups.items(), key=lambda kv: tuple(str(x or "") for x in kv[0])):
        entry = dict(zip(("scope", "variant", "workload", "payload_bytes", "workers", "client_threads",
                          "store_cap_mib", "seconds", "timeout_seconds", "applied_server_config_signature",
                          "limits_signature", "batch_items", "read_percent", "warmup_seconds"), key))
        entry["repeat_count"] = len(members)
        entry["medians"] = {m: median(vals) if (vals := [r[m] for r in members if isinstance(r.get(m), (int, float))]) else None for m in metrics}
        entry["outcomes"] = {k: [r["outcome"].get(k) for r in members] for k in ("rejected_items", "unknown_items", "failed_read_items", "store_limited", "zero_success", "error_count")}
        entry["sources"] = [r["source"] for r in members]
        entry["case_names"] = [r["name"] for r in members]
        entry["category"] = members[0]["category"]
        result.append(entry)
    return result


def category(row):
    name = row["name"].lower()
    if "client-control" in name or "client-thread-control" in name: return "client-thread-controls"
    if "full-index" in name: return "full-index-tuning"
    if "checkpoint" in name or "checkpoint" in row.get("workload", "").lower(): return "checkpoint-stress"
    if row["scope"] == "live-existing": return "live-existing-reads"
    if "capped" in name or "fresh" in name or "capped" in str(row["scope"]).lower() or "fresh" in str(row["scope"]).lower() or (row["scope"] == "live" and row["variant"] in ("capped", "fresh")): return "capped-live-vs-fresh"
    if "large" in name or (isinstance(row.get("payload_bytes"), int) and row["payload_bytes"] >= 1024 * 1024 and row["scope"] == "live"): return "large-buffer-stream"
    if row["scope"] == "main" and row["variant"] == "baseline": return "main-baseline-all5-worker-workloads"
    if row.get("workers") == 64: return "variant-64-worker-cases"
    return "other"


def matched_live_rows(groups):
    buckets = {}
    for row in groups:
        scope = str(row.get("scope", "")).lower()
        variant = str(row.get("variant", "")).lower()
        names = " ".join(row.get("case_names", [])).lower()
        if "capped-fresh" in scope or "capped-fresh" in names:
            tag = "fresh"
        elif "capped-live" in scope or "capped-live" in names:
            tag = "capped"
        elif "fresh" in scope or variant == "fresh" or "fresh" in names:
            tag = "fresh"
        else:
            tag = "capped" if "capped" in scope or variant == "capped" or "capped" in names else None
        if not tag: continue
        key_fields = ("workload", "payload_bytes", "workers", "client_threads", "store_cap_mib", "seconds", "timeout_seconds",
                      "applied_server_config_signature", "limits_signature", "batch_items", "read_percent", "warmup_seconds")
        key = tuple(row.get(k) for k in key_fields)
        buckets.setdefault(key, {})[tag] = row
    out = []
    for key, pair in buckets.items():
        if "capped" not in pair or "fresh" not in pair: continue
        capped = pair["capped"]["medians"].get("item_ops_per_second")
        fresh = pair["fresh"]["medians"].get("item_ops_per_second")
        if any(value is None for value in key[4:7]) or (key[7] is None and key[8] is None): continue
        out.append({"workload":key[0], "payload_bytes":key[1], "workers":key[2], "client_threads":key[3], "store_cap_mib":key[4], "seconds":key[5], "timeout_seconds":key[6], "applied_server_config_signature":key[7], "limits_signature":key[8],
                    "batch_items":key[9], "read_percent":key[10], "warmup_seconds":key[11],
                    "capped_source":pair["capped"]["sources"], "fresh_source":pair["fresh"]["sources"],
                    "capped_median_items_per_second":capped, "fresh_median_items_per_second":fresh,
                    "change_percent":round((capped / fresh - 1) * 100, 3) if isinstance(capped, (int,float)) and isinstance(fresh, (int,float)) and fresh else None})
    return out


def markdown(report):
    lines = ["# Remote Docker benchmark summary", "", f"Generated from `{report['input_directory']}`. This report preserves raw source JSON and host sidecars, and summarizes repeated runs with medians.", "",
             "Methods differ between the native Rust harness and Python pilots; no cross-method matched-performance claim is made. Native and Python pilot files are retained as diagnostics and excluded from grouped benchmark summaries. No SLO inference is made.", "",
             "## Sources", "", "| Source type | Count |", "| --- | ---: |"]
    for key, value in report["source_counts"].items(): lines.append(f"| {key.replace('_',' ')} | {value} |")
    lines += ["", "## Grouped medians", "", "| Category | Scope | Variant | Workload | Payload B | Workers | Client threads | Repeats | Items/s | Request p99 ms | Rejected / unknown | Store limited | Errors | Sources |", "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: | --- |"]
    for g in report["groups"]:
        med, out = g["medians"], g["outcomes"]
        sources = ", ".join(g["sources"])
        lines.append("| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} / {} | {} | {} | {} |".format(
            g["category"], g["scope"], g["variant"], g["workload"], g["payload_bytes"] or "—", g["workers"] or "—", g["client_threads"] or "—", g["repeat_count"],
            fmt(med.get("item_ops_per_second")), fmt(med.get("request_p99_ms")), compact(out["rejected_items"]), compact(out["unknown_items"]),
            compact(out["store_limited"]), compact(out["error_count"]), sources))
    lines += ["", "## Per-run evidence", "", "| Source | Case | Category | Items/s | Request p50 / p95 / p99 / max ms | Probe failures / missing storage |", "| --- | --- | --- | ---: | --- | --- |"]
    for row in report["samples"]:
        probes = row["probes"]
        failures = sum(p.get("failures", 0) for p in probes.values())
        missing = sum(p.get("missing_storage", 0) for p in probes.values())
        lat = " / ".join(fmt(row.get(k)) for k in ("request_p50_ms", "request_p95_ms", "request_p99_ms", "request_max_ms"))
        lines.append(f"| {row['source']} | {row['name']} | {row['category']} | {fmt(row['item_ops_per_second'])} | {lat} | {failures} / {missing} |")
    lines += ["", "## Matched live capped versus fresh cases", "", "Matched only on workload, payload, workers, and client threads. Rates are medians within each side; no row is emitted unless both sides exist.", "", "| Workload | Payload B | Workers | Client threads | Capped items/s | Fresh items/s | Capped change % | Sources |", "| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |"]
    for pair in report.get("matched_live_comparisons", []):
        lines.append("| {} | {} | {} | {} | {} | {} | {} | capped: {}; fresh: {} |".format(pair["workload"], pair["payload_bytes"] or "—", pair["workers"] or "—", pair["client_threads"] or "—", fmt(pair["capped_median_items_per_second"]), fmt(pair["fresh_median_items_per_second"]), fmt(pair["change_percent"]), ", ".join(pair["capped_source"]), ", ".join(pair["fresh_source"])))
    lines += ["", "## Logical counter deltas", "", "Per-run values are calculated from before/after status snapshots; missing fields remain null.", "", "| Source | Data sync ms/call | Journal ms/call | Witness ms/call | Index apply ms/publication | Index persist ms/call | Records/data sync | Writer queue wait ms/completed |", "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for r in report["samples"]:
        m = r["storage_metrics"]
        lines.append("| {} | {} | {} | {} | {} | {} | {} | {} |".format(r["source"], *(fmt(m.get(k)) for k in ("data_sync_ms_per_call", "journal_sync_ms_per_call", "witness_sync_ms_per_call", "index_apply_ms_per_publication", "index_persist_ms_per_call", "group_size_records_per_data_sync", "writer_queue_wait_ms_per_completed_item"))))
    lines += ["", "## Interpretation limits", "", "Counters are logical service measurements, not physical-device telemetry. Grouped rows report medians across repeats and retain each repeat in the JSON source records. Probes and server-side limited/error outcomes are reported explicitly. Capacity/store-limited cases are not presented as clean throughput results.", ""]
    return "\n".join(lines)


def fmt(value): return "—" if value is None else f"{value:.2f}" if isinstance(value, (int, float)) else str(value)
def compact(values):
    return ",".join(str(x) for x in values) if isinstance(values, list) else str(values)


def build_report(input_dir: Path):
    input_dir = input_dir.resolve()
    raw, sidecars, samples, auxiliaries, diagnostics, input_errors = {}, {}, [], {}, [], []
    files = sorted(input_dir.rglob("*.json"))
    report_paths = []
    for path in files:
        rel = path.relative_to(input_dir).as_posix()
        if path.name.endswith(".host.json"): continue
        try: blob = load_json(path)
        except (OSError, json.JSONDecodeError) as exc:
            input_errors.append({"source":rel, "error":str(exc)})
            continue
        raw[rel] = sanitize(blob)
        if isinstance(blob, dict) and blob.get("benchmark") in ("http_capacity", "remote_http", "remote_http_pilot"):
            report_paths.append((path, blob, rel))
        else: auxiliaries[rel] = sanitize(blob)
    source_counts = {"json_files_preserved": len(raw), "native_http_capacity_reports": 0, "pilot_reports_diagnostic_only": 0,
                     "python_pilot_reports_diagnostic_only": 0, "pilot_reports_excluded_from_groups": 0,
                     "conditioning_diagnostics": 0, "integrity_check_diagnostics": 0,
                     "host_sidecars": 0, "auxiliary_json_files": len(auxiliaries), "invalid_json_files": 0}
    source_counts["invalid_json_files"] = len(input_errors)
    for host_path in files:
        if not host_path.name.endswith(".host.json"): continue
        rel_host = host_path.relative_to(input_dir).as_posix()
        try: host_blob = load_json(host_path)
        except Exception as exc:
            host_blob = {"_parse_error": str(exc)}
            input_errors.append({"source":rel_host, "error":str(exc)})
        sidecars[rel_host] = sanitize(host_blob)
        source_counts["host_sidecars"] += 1
    for path, blob, rel in report_paths:
        host_path, host = find_sidecar(path)
        lower_name = rel.lower()
        diagnostic_kind = ("preconditioning" if "conditioning" in lower_name else
                           ("integrity-check" if "integrity-check" in lower_name else None))
        pilot = "pilot" in lower_name or blob.get("benchmark") != "http_capacity" or diagnostic_kind is not None
        if pilot:
            source_counts["pilot_reports_diagnostic_only"] += 1
            if diagnostic_kind == "preconditioning": source_counts["conditioning_diagnostics"] += 1
            if diagnostic_kind == "integrity-check": source_counts["integrity_check_diagnostics"] += 1
            if blob.get("benchmark") != "http_capacity": source_counts["python_pilot_reports_diagnostic_only"] += 1
            source_counts["pilot_reports_excluded_from_groups"] += 1
            diagnostics.append({"source":rel, "benchmark":blob.get("benchmark"), "method":blob.get("method"),
                                "diagnostic_kind":diagnostic_kind or ("pilot" if "pilot" in lower_name else "non-native-benchmark"),
                                "config":sanitize(blob.get("config") or {}), "summary":sanitize(blob.get("summary") or {})})
            continue
        source_counts["native_http_capacity_reports"] += 1
        safe_host = sanitize(host or {})
        meta = case_metadata(blob, host, rel)
        sample = summarize_sample(blob, meta, rel, safe_host)
        sample["category"] = category(sample)
        samples.append(sample)
    groups = median_groups(samples)
    return {"schema_version": 1, "input_directory": str(input_dir), "method_policy": "native HTTP capacity reports are grouped; native and Python pilot reports are preserved as diagnostics and excluded. No cross-method matched-rate claim.",
            "source_counts": source_counts, "samples": samples, "groups": groups, "matched_live_comparisons": matched_live_rows(groups),
            "diagnostic_reports": diagnostics,
            "raw_sources": raw, "host_sidecars": sidecars, "auxiliary_json": auxiliaries, "input_errors": input_errors}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, type=Path, help="directory containing raw JSON and optional .host.json sidecars")
    parser.add_argument("--output", required=True, type=Path, help="output JSON path; sibling .md is also written")
    args = parser.parse_args()
    if not args.input.is_dir(): parser.error(f"input directory does not exist: {args.input}")
    report = build_report(args.input)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    args.output.with_suffix(".md").write_text(markdown(report), encoding="utf-8")
    print(f"wrote {args.output} and {args.output.with_suffix('.md')}")


if __name__ == "__main__": main()
