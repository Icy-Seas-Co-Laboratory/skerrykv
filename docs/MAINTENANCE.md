# Deletion and maintenance

## Put the Fjall index on a separate drive

Create an empty, dedicated directory on the mounted SSD. Set `index_root` to
that directory in the store configuration.

```toml
[storage]
root = "/mnt/archive/skerry"
index_root = "/mnt/ssd/skerry-index"
index_min_free_mib = 256
```

SkerryKV claims the directory for this archive. The archive retains the
segments, mutation journal, store lock, and activation records. If you omit
`index_root`, Fjall generations live in `<storage.root>/index`.

For an existing v2 or v3 archive, stop the service and rebuild using the updated
configuration. This reconstructs the index from the archive journal, checks
the segment files, and selects the new generation. It retains the previous
generation on its original drive.

```sh
skerry rebuild-index --path /etc/skerry/config.toml
skerry serve --config /etc/skerry/config.toml
```

For a v1 archive, upgrade with its existing index before setting `index_root`.
Use the same configuration file for offline verification and vacuum. If the SSD
is lost, mount a replacement, create an empty index directory, and run the same
offline rebuild. If you want to return to local storage, remove `index_root` and
rebuild before starting the service. Startup reports an error when the selected
index is unavailable.

## Delete and collect objects

Delete an object by its 64-character BLAKE3 digest through the live service:

```sh
SKERRY_TOKEN=... skerry delete <hash> --connect http://127.0.0.1:7788
```

The service must have `SKERRY_TOKEN` configured. DELETE requires that service
administrator credential even on loopback; scoped MCP credentials do not grant
it. Deleting a missing object succeeds as an idempotent no-op. A successful
response makes the deletion durable subject to the storage synchronization
assumptions in [FORMAT.md](FORMAT.md). An interrupted request may have committed,
so retry it. A later PUT of the same bytes may create the object again.

Run `skerry gc --estimate` to preview one online pass. Add `--force` to preview
a forced pass. The preview reads sealed record headers and index entries without
reading object payloads or rewriting files. It reports candidate segments, source
bytes, bytes to copy, estimated segment-file savings, and the largest per-segment
free-space requirement including the configured reserve. With a separate index
drive, it also reports that drive's free-space requirement. The time estimate uses
the measured planning scan, projected rescanning, and the configured copy rate
limit. Filesystem syncs, journal publication, and waiting for readers can extend
the run. Concurrent writes and deletions can change the eventual result.

Run `skerry gc` to collect. The CLI prints progress to stderr and the final JSON
result to stdout. `skerry status --json` shows the latest manual or scheduled
pass under `gc.progress`, including the phase, counters, rates, and ETA when
there is enough information to compute one. `gc.running`, `gc.last_result`,
and `gc.last_error` report the run outcome. Use `--force` to bypass age,
cooldown, and garbage-ratio thresholds while keeping the copy budget, rate
limit, and free-space reserve.

Both commands require the service administrator credential. The HTTP equivalents
are `GET /v1/admin/gc` for the preview and `POST /v1/admin/gc` to collect. Both
accept `force=true`. Add `follow=true` to the POST to stream progress and the
terminal result. A started pass continues after a timeout or disconnect.

V2 journal checkpointing is enabled by default. It runs every
`checkpoint.interval_seconds` when journal growth since the prior checkpoint
reaches `checkpoint.min_journal_mib`. The service validates a snapshot against
the journal authority, copies changes made during the snapshot, then holds the
writer only for the bounded final suffix and durable activation. It removes the
old journal only after activation succeeds. See the checkpoint safety and disk
headroom details in [PERFORMANCE_UPGRADE.md](PERFORMANCE_UPGRADE.md).

To request a checkpoint immediately, use the service administrator token:

```sh
curl -H "Authorization: Bearer $SKERRY_TOKEN" \
  -X POST 'http://127.0.0.1:7788/v1/admin/checkpoint?force=true'
```

This HTTP route requires `SKERRY_TOKEN`; MCP scoped read, write, and maintenance
credentials do not authorize it. `force=true` bypasses the minimum journal-growth
threshold, but not correctness checks or the free-space reserve. Check
`GET /v1/status` for `checkpoint.running`, progress, `last_result`, and
`last_error`. The optional dedicated admin listener does not expose checkpoint
operations, so send this request to the primary listener.

Stop the service before running offline operations against its store. Each
operation acquires exclusive access and refuses a concurrently open store:

```sh
skerry upgrade --path ./data
skerry vacuum --path ./data --dry-run
skerry vacuum --path ./data
```

New stores use version 2. Existing version 1 stores require explicit `upgrade`
before deletion, GC, or vacuum. Older SkerryKV binaries reject version 2 stores;
upgrade all tools before activating the new format. `upgrade` prepares an older
store for deletion-aware maintenance. Vacuum
rewrites live data to reclaim obsolete data. Review the dry-run output and
ensure sufficient free space for the rewrite before running it. Logical
deletion and physical reclamation are not secure erasure: old data may remain
in filesystem snapshots, backups, device remapping, or other copies.

The `[gc]` configuration controls automatic collection; it is disabled by
default. Defaults are initial tuning values, not performance guarantees:

| Setting | Default |
|---|---:|
| enabled | false |
| interval_seconds | 1800 |
| min_garbage_ratio | 0.5 |
| delete_grace_seconds | 86400 |
| cooldown_seconds | 86400 |
| max_copy_mib | 1024 |
| max_bytes_per_second_mib | 25 |
| low_space_percent | 20 |
| target_free_percent | 30 |
| min_free_mib | 256 |

Online GC copies a whole source segment within one pass. A source whose live
copy size exceeds `max_copy_mib` stays in place until more of its contents become
obsolete, the budget is raised, or offline vacuum is run. Low-space pressure
does not bypass the grace or cooldown periods. Set thresholds and budgets for
the workload and available space. Percentages
must satisfy `low_space_percent < target_free_percent <= 100`, and the garbage
ratio must be finite and between 0 and 1 inclusive.

Importing a v2 store root filters its source through the source journal's live
namespace. Standalone segment directories and independent segment bundles without a store journal contain no
deletion history and are not logical backups: importing them can reintroduce
records deleted from the source store.

## Local validation and performance

The full Rust suite passed 112 tests. A real v0.1-to-v0.2 executable migration and maintenance smoke passed; see [acceptance evidence](ACCEPTANCE.md) and [smoke results](MAINTENANCE_SMOKE.json). Reproduce with:

```sh
python3 scripts/smoke-maintenance.py --binary target/release/skerry
# Add --legacy /path/to/skerry-v0.1.0 to exercise the real upgrade.
```

A small three-trial comparison on the same Mac used identical 128-object fixtures, 20 KiB payloads, loopback HTTP, 1 ms batching and GC disabled. Values are medians; this is a small warm-cache comparison, not the original larger benchmark matrix or a cold-disk test. The mixed workload uses eight clients and 25% new writes.

| Operation | v0.1 ops/s | v0.2 ops/s | v0.2 / v0.1 |
|---|---:|---:|---:|
| single_write | 79 | 46 | 0.59× |
| duplicate_write | 5,274 | 3,952 | 0.75× |
| random_read | 8,138 | 9,015 | 1.11× |
| batch64_write | 5,068 | 3,077 | 0.61× |
| mixed_25_percent_write | 1,885 | 1,019 | 0.54× |

[Raw comparison](V2_PROTOCOL_BENCHMARK.json) includes timings and executable hashes; `scripts/benchmark-protocol-v2.py` reproduces the workload. V2 adds mutation-frame and witness synchronization ahead of the existing index synchronization. Its additional durable write barriers cost throughput here; batching remains important. Duplicate/read differences are not isolated causal estimates. Earlier v0.1 benchmark gains must not be advertised as v0.2 performance.

V0.3.0 adds periodic v2 journal checkpoints to bound journal growth; this does not replace the journal as recovery authority or remove tombstones needed to fence old imports. Tombstones must not be dropped merely by age. Future durability-barrier changes still require crash tests and remeasurement.
