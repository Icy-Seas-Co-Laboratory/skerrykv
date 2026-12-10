# Remote Docker benchmark evidence

The [assessment](../../../docs/REMOTE_DOCKER_ASSESSMENT_2026-10-30.md) describes the findings. The [generated tables](../../../docs/REMOTE_DOCKER_BENCHMARK_RESULTS_2026-10-30.md) cover every primary run.

`results.json.gz` contains the complete generated JSON report, including 152 native load trials, separately labeled pilot/conditioning/integrity diagnostics, raw source JSON, host sidecars, methods, provenance, cleanup records, and original/normalized sysstat captures. Payload bodies and authentication credentials are not included. `manifest.json` records compressed and uncompressed hashes.

To inspect the archive:

```sh
gzip -dc benchmarks/results/docker-2026-10-30/results.json.gz > /tmp/skerry-docker-results.json
```

To regenerate the tables, extract the report's `raw_sources` and `host_sidecars` dictionaries to an isolated directory, preserving their relative filenames, then run:

```sh
python3 scripts/summarize-remote-docker.py --input /path/to/extracted-sources --output /tmp/regenerated-results.json
```

The sibling Markdown file is generated automatically. The local input-directory string will differ; grouped measurements should agree. The archived collection methods explain Docker setup, private reflink copies, workload parameters, and cleanup.

Use `examples/http_capacity_bench.rs` for native load generation. External targets are read-only with `--existing-fixtures-file`; generated workloads require explicit write authority, a new owned-hash manifest, and a finite byte budget. Supply credentials through `SKERRY_BENCH_TOKEN`, never a URL or saved argument. Use a fresh random seed for generated external-write tests. A manifest records offered generated hashes, including unknown outcomes; it is not an ownership check for arbitrary existing objects.

External mode never changes the target's configuration or stops its process. Applied configurations for this campaign are preserved separately in host sidecars. In particular, the server's `[cache] index_mib` is distinct from the harness's `--cache-mib` payload-cache setting.
