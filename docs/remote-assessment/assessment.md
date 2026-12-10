# Remote SkerryKV / Pelagia host assessment

These are the initial observations before load generation. See the [completed benchmark assessment](../REMOTE_DOCKER_ASSESSMENT_2026-10-30.md) for controlled results and final cleanup evidence.

Captured read-only on 2026-10-30 UTC from `plankline-7` via passwordless SSH. Docker access used `sudo -n docker`. No workload was run and no containers were changed.

## Host and storage

- x86_64 dual socket Intel Xeon E5-2699 v4, 44 physical cores / 88 threads, two NUMA nodes, 110 MiB L3, AVX2.
- 251 GiB RAM; ~205 GiB available. 8 GiB swap, ~464 MiB used.
- `/storage`: 19.6 TiB XFS on rotational PERC H730 Mini, ~4.5 TiB used and ~16 TiB free. This is the backing device for the Skerry volume.
- `/`: 229 GiB ext4 on Samsung 850 EVO SSD, ~70 GiB used.
- Skerry volume `/storage/docker/volumes/pelagia_skerry_data/_data` mounts at `/var/lib/skerry`. Compose project directory is `/storage/src/Pelagia/deploy/docker` with override at `/storage/deploy/pelagia.override.yaml`.
- Remote host has Python 3 but no `cargo` or `rustc` found on PATH. Local checkout has both Rust tools.

## SkerryKV

- Container `pelagia-skerry-1`, image `skerrykv:local`, image ID `sha256:e3c0fe70190c3160...f906e4dff`, image created 2026-10-30 07:32:52 -08:00, started 2026-10-30 15:42:42 UTC; healthy. Version `skerry 0.4.1`.
- No Docker CPU or memory limits. Status is ready/healthy, `stats_stale=false`, no errors; listener `0.0.0.0:7788`.
- Policy `ssd`, 32 read workers, one configured writer lane, 256 virtual shards, 8 GiB segment capacity.
- Status snapshot: 38,856,742 objects; 1.3976 TB payload / 1.4001 TB physical; 2.886 GB index; 165 segments. Counters: 119,819 reads; 3,844,900 writes; 34,665 write batches. Cumulative read p50/p95/p99 = 100.4/195.0/219.5 ms. Cumulative queue wait counters are very high, while current read/write queues and in-flight requests are zero. Treat those cumulative values cautiously without checking metric semantics or a controlled live workload.
- No status counters changed between samples 20 seconds apart: no current application activity was visible in that interval. Host load average was 2.4 on 88 threads; sampled CPU idle ~96.6%; `/storage` device sample was 0% utilized with ~50 writes/s (~409 KiB/s).
- Docker stats snapshot: Skerry 4.36% CPU, 2.96 GiB RSS, 102 PIDs; cumulative block I/O 73.2 GB read / 84 GB written. Postgres 16 healthy and at 108.84% CPU in that single snapshot (about 1.09 cores), 931 MiB RSS, 101 PIDs. Pelagia includes 28 worker, 16 universal-worker, and 16 fio containers; workers had near-zero CPU at the snapshot. These are instantaneous snapshots, not evidence of sustained saturation.

## Other

- The `pelagia/backend:local` image has `httpx` and `blake3`; `aiohttp` is absent (checked with a network-disabled throwaway container).
- `skerry-config-allowlist.json` includes only the nonsecret `storage.root` and `server.listen` values; the config itself was not copied.
- `status-1.txt` and `status-2.txt` are safe CLI status snapshots; `iostat-sample.txt` contains device counters. No environment variables or auth/token fields were read or saved.
