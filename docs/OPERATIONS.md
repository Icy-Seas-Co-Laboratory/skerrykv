# SkerryKV operations reference

SkerryKV is a native Rust service for immutable binary objects. A BLAKE3 hash identifies each object; Fjall stores compact locations, while payloads live in append-only UUIDv4 segment files. It suits write-once/read-many archives and small binary datasets. No external database or Docker installation is required for native use.

The MVP uses one storage volume, bounded hash-shard write scheduling with optional parallel append lanes, serialized durable publication, concurrent verified positional reads, SSD/HDD scheduling, and a bounded second-hit SLRU payload cache. Every successful PUT is synchronized. See [architecture](../ARCHITECTURE.md), [disk format](FORMAT.md), [batch protocol](PROTOCOL.md), and [implementation evidence](ACCEPTANCE.md).

See the [0.3.0 worker, cache, and streaming benchmark results](PERFORMANCE_UPGRADE_RESULTS.md), the [performance improvements and rerun](../benchmarks/IMPROVEMENTS.md) and original [Pelagia KVStore2 comparison](../benchmarks/COMPARISON.md) for measured read/write tradeoffs, review findings, and a reproducible benchmark harness.

See the [cumulative performance comparison](MULTI_WRITER_REVIEW.md), [filterable benchmark results](MULTI_WRITER_RESULTS.html), and [append-lane configuration](MULTI_WRITER.md) for measurements through 64 clients, writer scheduling, and its store-version boundary.

Download native binaries from [GitHub Releases](https://github.com/Icy-Seas-Co-Laboratory/skerrykv/releases/latest). See [installation and release instructions](RELEASES.md).

## Development and native startup

Install stable Rust (minimum 1.90 for the locked dependencies), native C/C++ build tools, and CMake for the MCP TLS backend. Packaged executables need none of these build tools.

```sh
./scripts/dev.sh             # foreground headless service
./scripts/dev.sh --tui       # service with dashboard
cargo run -- serve --tui     # creates config.toml and ./data if absent
```

PowerShell:

```powershell
./scripts/dev.ps1
./scripts/dev.ps1 -Tui
cargo run -- serve --tui
```

Build a standalone executable:

```sh
cargo build --release --locked
./target/release/skerry init --path ./archive
./target/release/skerry serve --config ./archive/config.toml
```

On Windows use `.\target\release\skerry.exe`. Native deployments run in the foreground; use your operating system's service manager if needed. CI tests and packages Windows x86-64, Linux x86-64/ARM64, and macOS Intel/Apple Silicon. Version tags publish verified archives and checksums to GitHub Releases.

```sh
skerry health
skerry status
skerry tui --connect http://127.0.0.1:7788
skerry stop
skerry --help
```

`health`, `status`, `stop`, and cache commands accept `--url`. `health` exits unsuccessfully when the service reports an unhealthy status. Set `SKERRY_TOKEN` in the client environment when authentication is enabled. Use `Ctrl+C` or SIGTERM to drain and persist the service. A second writable or maintenance process fails on the exclusive store lock.

## Docker

The container listener is non-loopback, so authentication is required even with host loopback publication. Set a token before starting:

```sh
export SKERRY_TOKEN="$(openssl rand -hex 32)"
docker compose up -d --build
docker compose exec skerry skerry tui
# A named container also supports: docker exec -it <container> skerry tui
docker compose down
```

PowerShell can set `$env:SKERRY_TOKEN` to a randomly generated secret. Compose inherits this token for both the server and commands executed inside the container. Do not commit it. The default host mapping is `127.0.0.1:7788:7788`.

The image runs as an unprivileged user and stores configuration and data under `/var/lib/skerry`, backed by the `skerry-data` named volume. Named volumes receive image ownership on initial creation. For bind mounts, grant the container user read/write access to the entire store, including its lock, index, and segment directories. Do not share a live store with another service. The health check queries the actual service; SIGTERM initiates graceful shutdown. Use TLS through a trusted reverse proxy for remote access.

## HTTP API

```sh
printf 'example binary payload' > example.bin
curl -sS -H 'Content-Type: application/octet-stream' \
  --data-binary @example.bin -X PUT http://127.0.0.1:7788/v1/objects
# {"hash":"<64 hex characters>","duplicate":false}
curl -f http://127.0.0.1:7788/v1/objects/<hash> -o recovered.bin
curl -I http://127.0.0.1:7788/v1/objects/<hash>
curl http://127.0.0.1:7788/v1/status
curl http://127.0.0.1:7788/v1/metrics
```

When configured, add `-H "Authorization: Bearer $SKERRY_TOKEN"`. All endpoints except health require the configured token, including loopback clients. Non-loopback listeners refuse startup without one. Tokens are read from the environment and excluded from configuration/status. MCP scoped tokens additionally allow only their native object read/write routes; administrator status and control endpoints remain separate. Proxy forwarding headers do not bypass authentication.

| Method | Route | Response |
|---|---|---|
| GET | `/v1/health` | JSON, 503 if unhealthy |
| GET | `/v1/status` | Actual storage, I/O, and cache counters |
| GET | `/v1/metrics` | Prometheus text exposition |
| PUT | `/v1/objects` | Raw upload; JSON canonical hash and duplicate flag |
| GET / HEAD | `/v1/objects/{hash}` | Raw bytes / existence |
| DELETE | `/v1/objects/{hash}` | Delete by hash; service administrator credential required; idempotent 204 |
| POST | `/v1/objects/batch-put` | Streaming binary per-item results |
| POST | `/v1/objects/batch-get` | Streaming binary payloads and statuses |
| POST | `/v1/objects/batch-delete` | Streaming binary per-item delete results; service administrator credential required |
| GET | `/v1/cache/stats` | Cache counters |
| POST | `/v1/admin/cache-clear` | Evict resident payload cache |
| GET | `/v1/admin/gc` | Estimate the work and savings for one pass; service administrator credential required |
| POST | `/v1/admin/gc` | Run a collection pass; service administrator credential required |
| POST | `/v1/admin/checkpoint` | Checkpoint the v2 journal; service administrator credential required |
| POST | `/v1/admin/shutdown` | Begin graceful shutdown |

GET supports `?priority=interactive`, `normal`, or `bulk`. Batch GET defaults to input order; `?ordered=false` permits completion order. The [binary protocol specification](PROTOCOL.md) includes layouts and failure semantics. Batch PUT allows partial success; previously committed items survive a malformed suffix. Batch DELETE is ordered, bounded by `resources.max_batch_items`, and uses per-item durable results without a cross-item transaction. It requires a v2 or later store and the configured service administrator credential. A retry after an unknown outcome can delete a concurrent re-upload, so retain/overwrite coordination belongs to the caller. Clients must consume responses while streaming large requests to avoid transport backpressure deadlocks.

Use the service administrator token in `SKERRY_TOKEN` and run `skerry batch-delete <digest> <digest> --connect <url>`. The command reports each acknowledged digest and exits with an error on an incomplete or failed batch.

## Dashboard and cache

`serve --tui` embeds the dashboard; `tui --connect <url>` attaches independently. `q` detaches, `r` refreshes, `Tab` changes panels, `?` shows help, `c` clears cache, and `s` requests shutdown with explicit Enter confirmation. Detaching an embedded dashboard leaves the foreground service running. With `tui --config <file>`, an offline local endpoint offers a launch key; detaching leaves that child service running and `stop` shuts it down.

The dashboard displays measured counters and rates. Latency percentiles summarize the latest 4,096 completed GET/PUT calls, including queue waits. They are not physical disk latency percentiles. Storage errors and coordinator events appear in the logs panel. General tracing output goes to the process log stream; embedded TUI mode writes to `<store>/logs/skerry.log`.

```sh
skerry cache stats
skerry cache clear
```

The payload cache uses bounded second-hit history and probation/protected SLRU segments. Its payload, Fjall block-cache, and estimated metadata budgets are independent. The default per-object cache cap is 8 MiB; the 64 MiB metadata budget can impose a lower effective resident-entry count than `max_entries`. Shards each receive fixed budget shares, so hash skew can leave capacity unused. Evicted buffers still held by responses remain charged until their last reference drops. Cache clear cannot reclaim active response references immediately. See [performance and memory controls](PERFORMANCE_UPGRADE.md) before increasing cache budgets.

## Configuration

`init --path <directory>` creates a store and its `config.toml`. Relative `storage.root` paths resolve against the configuration file directory. Environment overrides are `SKERRY_LISTEN`, `SKERRY_ROOT`, and `SKERRY_TOKEN`. Explicit command destination/configuration options select the store or endpoint; unknown TOML keys fail validation. `config.example.toml` supplies a starting configuration. The [0.3.0 performance upgrade note](PERFORMANCE_UPGRADE.md) explains streaming, cache, memory-budget, disk-reserve, and checkpoint settings.

All fields have defaults:

| Setting | Default | Meaning |
|---|---:|---|
| `server.listen` | `127.0.0.1:7788` | Numeric IP and port |
| `server.admin_listen` | unset | Optional monitoring/shutdown listener with separate request capacity |
| `server.request_timeout_seconds` | 120 | Handler deadline |
| `server.shutdown_timeout_seconds` | 30 | HTTP drain interval before final writer persistence |
| `storage.root` | `./data` | Archive files, journal, and activation records |
| `storage.index_root` | `<storage.root>/index` | Directory for Fjall generations. Relative paths resolve against the config file. |
| `storage.index_min_free_mib` | 256 | Free-space reserve for a separately configured index directory |
| `storage.min_free_mib` | 256 | Global minimum free-space reserve before writes |
| `segments.max_size_bytes` | 8589934592 | Segment limit including header/footer |
| `segments.growth_factor` | 1 | 1 disables growth; 2 enables logical geometric file growth |
| `writes.batch_max_records` | 512 | Maximum coordinated write group |
| `writes.batch_max_delay_ms` | 1 | Maximum accumulation window; existing configs retain their value |
| `writes.max_pending_mib` | 256 | Writer payload budget; HTTP ingress has a separate budget of the same size |
| `writes.batch_max_bytes_mib` | 16 | Write aggregation target, not request admission capacity |
| `reads.policy` | `ssd` | `ssd` or `hdd` |
| `reads.max_concurrency` | 32 | Concurrent read operations |
| `reads.hdd_window_ms` | 4 | HDD accumulation window |
| `reads.queue_items` | 1024 | Bounded read channel |
| `resources.max_object_mib` | 64 | Largest admitted/read payload |
| `resources.max_inflight_read_mib` | 256 | Allocated read buffers, including retained response references |
| `resources.max_open_segments` | 256 | Cached segment reader handles; writer/index handles are additional |
| `resources.max_requests` | 128 | HTTP admissions and coordinator request permits |
| `resources.read_reserved_requests` | 0 | Shared request slots withheld from writes so reads can enter during write saturation; must be below `max_requests` |
| `resources.max_batch_items` | 4096 | Frames per batch request |
| `resources.max_inflight_per_batch` | 32 | Concurrent batch items |
| `resources.admission_timeout_ms` | 5000 | Maximum wait for request capacity |
| `resources.admin_max_requests` | 8 | Separate admin/monitoring request capacity |
| `cache.payload_mib` | 256 | Payload allocation budget; 0 disables |
| `cache.index_mib` | 128 | Fjall block-cache budget |
| `cache.max_entries` | 1000000 | Independent resident payload entry cap |
| `cache.max_object_mib` | 8 | Larger individual objects bypass the payload cache |
| `cache.metadata_mib` | 64 | Estimated cache index/history metadata bound |
| `cache.shards` | 16 | Power-of-two shard count; per-shard budgets can fragment capacity |
| `cache.admission_entries` | 65536 | Bounded second-hit tracking entries |
| `cache.admission_window_seconds` | 300 | Second-hit eligibility window |
| `logging.level` | `info` | Tracing filter fallback; `RUST_LOG` overrides |

Buffered objects must fit a segment with framing overhead; large streaming objects have their own limit and use temporary files. Resource limits must fit the configured buffered object and stream chunk. The reported configured application budget is not a whole-process RSS bound: database memtables, runtime and network/TLS buffers, allocator overhead, and checkpoint scratch state also use memory. A full read buffer budget produces a retryable resource error rather than waiting indefinitely behind slow responses. Accepted TCP connections are capped at twice `resources.max_requests`, including idle sockets. See [performance and memory controls](PERFORMANCE_UPGRADE.md) for streaming deadlines and disk-reserve behavior.

### Read scheduling metrics

The existing `queue_wait_ms` counter retains its historical meaning: it sums queue delay from logical read entry through worker dispatch, plus writer-lane queue delay. In `/v1/status`, `read_admission_wait_ms` separates the read time spent acquiring shared request capacity and the admission lock. `read_dequeue_wait_ms` now begins only after the request is actually enqueued and ends when the dispatcher takes it; `read_worker_wait_ms` measures waiting for a read-worker slot. These timers are summed per object. The `read_lookup_dispatch_ms` and `read_snapshot_wait_ms` counters are summed per scheduler batch. They measure blocking-pool dispatch and acquiring the published index snapshot, respectively. The same timers appear as cumulative seconds in `/v1/metrics`. Cache hits bypass this scheduler.

Set `resources.read_reserved_requests` when mixed read/write measurements show admission contention. With `read_reserved_requests = 16` and `max_requests = 128`, writes can use up to 112 slots, leaving 16 for reads and other non-write requests. The default `0` preserves the shared-pool behavior.

For a large index with frequent point reads and duplicate PUTs, tune `cache.index_mib` independently of the payload cache. Fjall's block cache can retain index data and Bloom filters above the operating system's page cache. Compare lookup and admission time under the same workload after warming the larger cache, and track resident memory and disk traffic. Duplicate PUTs can take index and writer-lane time even when durable append and sync counters stay flat.

## Verification, recovery, and imports

Stop the service before maintenance:

```sh
skerry stop
skerry verify --path ./archive
skerry rebuild-index --path ./archive
# Only after assessing the possible recovery of unacknowledged active records:
skerry rebuild-index --path ./archive --salvage
skerry import-segments --source ./other-archive --path ./archive
```

Normal startup opens from persisted metadata without scanning object records or hashing segment payloads. V2 startup replays only journal transactions after the durable index cursor. It checks segment headers, lengths and seal metadata, discards uncommitted active tails, and reconciles interrupted seals. Missing files or truncated committed data still fail startup; payload corruption is detected on read or by explicit `skerry verify --path ./archive`. Older indexes without a replay cursor need one initial journal replay (v1 needs one index count), then subsequent startups use the fast path. Startup work still scales with segment count and unapplied transactions, rather than total payload bytes. Synchronization failures fault the writer; restart/recovery is required before further writes. Existing validated reads may continue.

For legacy v1 stores, a default disaster rebuild includes validated sealed segments and excludes active files; `--salvage` additionally permits recovery of verified active prefixes, including potentially unacknowledged records. For v2 stores, rebuild replays the selected mutation journal, preserving committed active objects and deletion history. Neither format reconstructs client acknowledgment history. The old index generation remains available; checksummed activation records select the latest generation. Invalid newest activation records do not silently fall back to a stale generation.

Import copies sealed segments while both stores are offline. It verifies staged bytes, synchronizes the destination, then publishes index mappings. Existing object mappings win; redundant retained physical payloads are reported. A conflicting UUID is an error. The source remains unchanged. V2 import honors source live mappings and destination deletion fences. Unknown unreferenced files are retained for inspection or explicit full vacuum; known retired segments are cleaned automatically.

## Deletion and maintenance

`skerry delete <hash>` deletes through the running service using `SKERRY_TOKEN`;
pass `--connect` for another service. The DELETE endpoint requires a configured
service administrator token even on loopback. Repeating a delete is safe; it
returns HTTP 204 whether the object existed or was already absent. MCP has no
delete tool, and scoped MCP credentials cannot call the native delete route.

Preview an online pass with `skerry gc --estimate` and run it with `skerry gc`.
Both commands accept `--force` and require the service administrator credential.
Follow the current pass with `skerry status --json`. Use
`skerry upgrade --path ./data` and `skerry vacuum --path ./data` with the
service stopped. New stores use v2; existing v1 stores need explicit upgrade,
and older binaries reject v2 stores. `skerry vacuum --path ./data --dry-run` reports the planned
work. These commands require exclusive access to the store. Deletion changes
logical visibility; physical reclamation is not secure erasure. See
[maintenance](MAINTENANCE.md) for operating details and GC settings.

## Model Context Protocol (MCP)

MCP is enabled at `/mcp` for the loopback service and defaults to read-only. It uses the existing store, coordinators, durability rules, verified reads, and cache. Start the service first, then attach an MCP client through the native stdio bridge:

```sh
skerry mcp stdio --connect http://127.0.0.1:7788
skerry mcp status
```

Example for clients supporting an `mcpServers` JSON configuration:

```json
{
  "mcpServers": {
    "skerrykv": {
      "command": "/absolute/path/to/skerry",
      "args": ["mcp", "stdio", "--connect", "http://127.0.0.1:7788"]
    }
  }
}
```

The stdio process never opens a store or acquires its lock; stdout is protocol-only. On Windows use the actual path to `skerry.exe`. For authenticated local access supply `SKERRY_MCP_TOKEN` through the client's secret environment.

Tools inspect service/segment/object state, retrieve complete small objects, put deduplicated objects when explicitly authorized, and run bounded online verification jobs. The `skerry://objects/{hash}` resource template provides binary resources without enumerating every object. Inline retrieval and MCP PUT default to 128 KiB; larger retrievals return explicit native HTTP instructions. List pages default to 100. The dashboard includes an MCP panel with measured counters and latency.

Use separate `SKERRY_MCP_READ_TOKEN`, `SKERRY_MCP_WRITE_TOKEN`, and `SKERRY_MCP_MAINTENANCE_TOKEN` secrets. Writes additionally require `[mcp] read_only = false`; verification requires `allow_verification = true`. The native administrator token grants only read through MCP. Scoped read credentials can retrieve large objects through native HTTP without gaining administrator access.

Remote Streamable HTTP requires HTTPS and an explicitly configured compatible MCP OAuth authorization gateway. A simple public static token is not advertised as OAuth compatibility. Non-loopback MCP refuses startup without gateway configuration; disable MCP for a non-MCP native deployment. Origin/Host validation, per-client rate limits, shared global admission, response-memory limits, and scope checks apply. Docker disables MCP by default until the gateway deployment is configured explicitly.

See [MCP setup, tools, permissions, limits, client examples, and gateway contract](MCP.md).

## Benchmarking and validation

```sh
skerry bench --path ./bench-store --objects 1000 --bytes 20480 --workers 4
skerry bench --path ./bench-suite --objects 200 --suite
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --locked
```

Benchmarks create isolated stores under `<path>/bench-suite/<run UUID>/`: use a disposable destination. Results are measured logical throughput and wall-clock latency. The suite runs 44 scenarios across SSD/HDD policies: 5/20/32/128 KiB and mixed-size ingestion, sequential/concurrent writes, random single and ordered/completion batch reads, and concurrent mixed reads/writes. It reports index lookup, queue and storage timings, utilization, and cache/dedup counters. CPU/RSS measurements are unavailable. It does not evict the operating-system page cache or claim cache-cold/physical-device measurements.

## Durability assumptions and current limits

A successful PUT follows segment synchronization, atomic index publication, and Fjall journal synchronization. Retrying an interrupted request is safe: an unacknowledged object may already exist. These guarantees depend on the filesystem and device honoring synchronization. Native process-termination tests do not establish power-loss safety. Unix directory synchronization is used for new files/control records; Windows directory-entry durability requires additional filesystem/hardware validation.

The current version has one volume, no replication, no S3/RocksDB adapters, no automatic cache resizing, and no physical-device telemetry. HDD scheduling sorts a bounded window by priority, segment, and offset with aging; it does not merge physical reads through gaps. Ordered batch reads are sequential to guarantee progress without an unbounded reorder buffer. See [acceptance evidence and remaining limits](ACCEPTANCE.md) for platform verification and test scope.

Startup lifecycle, readiness, index-generation listing, and verification progress are documented in [verification and status](VERIFICATION.md). Use `/v1/ready` for traffic readiness; `/v1/health` reports API liveness.

The [HTTP capacity benchmark suite](HTTP_CAPACITY_BENCHMARKS.md) exercises 4, 8, 16, and 32 client workers across write, batch, mixed, and read patterns, with status/metrics probes and explicit regression budgets.
