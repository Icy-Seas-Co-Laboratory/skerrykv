# Pelagia SkerryKV Docker performance assessment

Measured on 2026-10-30, America/Anchorage, over passwordless SSH to `100.64.0.22` (`plankline-7`).

**The strongest improvement is increasing `cache.index_mib` from 128 to 4096.** In copies of the full production namespace, this increased unique-write throughput about 17.5× and 64-item batch throughput about 19.6×. Larger-budget follow-ups sustained approximately 7,709 unique writes/s and 11,919 batch objects/s. This preserves the existing durable acknowledgment protocol.

This is the **Fjall block/index cache**. It is separate from Skerry's payload cache. The production configuration was not changed, its process was not restarted, and its store capability remains version 2.

See the [complete result tables](REMOTE_DOCKER_BENCHMARK_RESULTS_2026-10-30.md), [compressed source dataset](../benchmarks/results/docker-2026-10-30/results.json.gz), and [artifact manifest](../benchmarks/results/docker-2026-10-30/manifest.json). The archive contains individual reports, effective test configurations, host sidecars, executable identifiers, preparation results, cleanup evidence, and collection methods.

## Deployment inspected

| Item | Observed state |
| --- | --- |
| Service | `pelagia-skerry-1`, SkerryKV 0.4.1 |
| CPU | Two Xeon E5-2699 v4 sockets; 44 physical cores / 88 logical CPUs |
| Memory | About 251 GiB total; 205 GiB available at baseline |
| Storage | `/storage`, XFS on rotational PERC H730 Mini storage; about 16 TB free |
| Shared resources | Postgres and Pelagia workers also use this host/storage |
| Namespace | 38,856,742 indexed objects; 1.398 TB logical payload; approximately 2.89 GB index |
| Defaults in effect | One writer lane, 1 ms gathering, 128 request permits, 32 per-batch in-flight items, 256 MiB pending-write budget |
| Caches | 128 MiB Fjall index cache; 256 MiB payload cache |
| Maintenance | Checkpointing enabled; online GC disabled |
| Docker limits | No configured Skerry CPU or memory quota |

The on-disk configuration contains only listener and storage-root overrides; other settings use the deployed executable's defaults. Worker inventory included 28 regular, 16 universal, and 16 file-I/O containers. This inventory does not mean every worker was actively processing. Skerry's counters were unchanged over the initial 20-second observation, and the host was mostly idle.

## Full-namespace cache and writer comparisons

The production filesystem supports reflinks. A private copy of the complete store was created with `cp --reflink=always`, with no hardlinks. All source file sizes, modification times, and inode identities were unchanged across the copy. It took 0.138 seconds and initially allocated approximately 340 KiB of additional filesystem space. This was a quiescent benchmark copy, not a general backup procedure.

Each measured copy opened with the expected 38.9 million objects. Existing payloads were checked by hash, and a short write-conditioning pass preceded measurement. New writes went only into private copies. Copies were destroyed afterward, including the master, so they do not pin future production reclamation.

Results below use 64 client workers and 4 KiB objects. Batch requests contain 64 objects. Values are medians of two runs:

| Full-store configuration | Unique objects/s | Unique request p99 ms | Batch objects/s | Batch request p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Deployed defaults: 128 MiB index cache, one lane | 444 | 209 | 597 | 6,984 |
| 4 GiB index cache, one lane | **7,793** | **25** | **11,679** | **399** |
| 128 MiB index cache, four lanes | 500 | 229 | 598 | 6,870 |
| 4 GiB index cache, four lanes | 8,802 | 20 | 15,100 | 305 |
| 128 MiB index cache, eight Tokio threads | 446 | 229 | 597 | 6,979 |

The fast configurations reached the initial 128 MiB new-write cap. They are bounded burst measurements, rather than five full seconds of continuous offering. Two additional one-lane, 4 GiB-cache runs used a 1 GiB cap:

| Confirmation | Actual duration | Objects/s | Request p99 ms | Byte cap reached |
| --- | ---: | ---: | ---: | --- |
| Unique writes | 25.01 s | 7,709 | 26.6 | No |
| 64-item batch writes | 10.29 s | 11,919 | 401.8 | No |

The index timing counters support the cache finding. In representative unique-write runs, index application fell from 21.17 to 0.57 ms/publication while group sizes stayed similar, about 36–38 records. Data synchronization stayed around 0.47–0.50 ms/call. In representative batch runs, index application fell from 48.72 to 1.62 ms/publication. These timers cover the complete index-apply operation, including count lookups and backend batch commit; they do not isolate an individual Fjall function.

Four writers alone did not resolve the large-namespace bottleneck. After fixing cache capacity, four writers added approximately 29% batch throughput in the short controls. That is a useful staged option, but it activates sticky capability version 3, increases active segment space, and warrants target-host crash/recovery and GC validation before rollout.

## Existing live namespace versus a fresh store

Six bounded tests wrote generated benchmark objects into the actual service, paired with fresh-store controls using the same deployed image, request parameters, byte caps, and server policies. Pair ordering alternated. These are namespace-cost comparisons with short offering windows and complete request drain, not production arrival-rate SLOs.

At four clients, unique writes measured 277 objects/s in the live store versus 1,082/s in the fresh control. At 16 clients the corresponding rates were 383 versus 3,453/s. At 64 clients, 250-item batch requests measured approximately **653 objects/s live versus 15,051/s fresh**. The small-index results substantially overestimate capacity for the deployed namespace with its original cache setting.

All 29,780 generated test hashes were subsequently deleted with successful acknowledgments. Sampled deleted hashes returned 404. The original object count and logical payload total were restored exactly. Approximately 118 MiB of append-only record bytes remain for future reclamation; no full-store vacuum was run. The service remained ready, with its original PID, image, configuration, and capability version.

## Concurrency and access patterns

The fresh-store baseline uses two repetitions per workload. Mixed load is 80% reads, 20% new writes, with 32 KiB objects. Batch writes use 250 × 4 KiB objects. Reads below use small warmed fixtures and a 256 MiB payload cache:

| Client workers | Unique writes/s | Batch objects/s | Mixed ops/s | Warm 32 KiB reads/s | Duplicate PUT/s |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 1,017 | 12,387 | 3,909 | 9,094 | 8,425 |
| 8 | 1,966 | 15,019 | 7,274 | 15,127 | 14,365 |
| 16 | 3,436 | 15,013 | 12,685 | 14,781 | 18,144 |
| 32 | 6,440 | 15,066 | 16,727 | 14,039 | 17,422 |
| 64 | 9,568 | 14,972 | 15,133 | 12,963 | 17,273 |

Increasing clients was not uniformly beneficial. Read and mixed throughput plateaued or declined before 64 clients. Use global KV concurrency/queue-age feedback rather than treating worker count as a throughput target.

Read-only tests also used existing production objects. References were sampled from the first 64 records of segment files, filtered with HEAD, then fetched and hash-verified before measurement. This warms the OS cache and can populate the application cache. It is not a uniform full-archive or cold-HDD benchmark.

| Clients | Existing objects ≤512 KiB, mean ~319 KiB: GET/s | Existing objects >512 KiB, mean ~912 KiB: GET/s |
| ---: | ---: | ---: |
| 4 | 1,638 | 807 |
| 8 | 3,174 | 1,923 |
| 16 | 4,964 | 1,850 |
| 32 | 3,729 | 1,579 |
| 64 | 3,518 | 1,607 |

Before these repeated-read tests, production had 119,819 payload-cache misses and zero admissions/hits. Its second-hit policy requires qualifying repeated reads within five minutes; streamed reads also have a separate path. Increasing payload capacity alone does not address the observed index bottleneck. Trace reuse and admission-window behavior before assigning substantially more memory to payload caching.

Fresh-store 16 MiB streaming tests reached approximately 500–543 MiB/s for PUT and 1,075–2,636 MiB/s for warmed GET across 4/16/64 clients. The latter are application/cache transfer rates, not physical disk bandwidth. Stream upload/read limits remained two/four.

## Batch size, maintenance, and status reliability

With the original index cache on full-store copies, 64 clients had approximately the same aggregate throughput at different batch sizes, but very different request tails:

| Objects per request | Objects/s | Request p99 |
| ---: | ---: | ---: |
| 32 | 593 | 3.72 s |
| 64 | 597 | 6.98 s |
| 250 | 605 | 26.23 s |

The client source defaults to 250 objects / 64 MiB and a 30-second socket timeout. That is not a 30-second total request deadline: a batch can continue longer while making progress. The native benchmark uses a total request timeout, so its deadline must not be equated with Pelagia's socket setting. Long batches still increase pause latency and retry exposure. The client exposes partial acknowledgments in `SkerryKVBatchError`; callers do not currently use them to resume just missing items. Worker-level retry can repeat already committed writes. Main frame ingestion/preprocessing also performs individual PUTs, while ROI/mask and embedding paths use batches. The storage client source hash matched the running worker's file. See the [Pelagia source review](remote-assessment/pelagia-client-review.md).

A separate 60-second growing-store checkpoint test sustained 13,750 batch objects/s, completed five checkpoints, and had another checkpoint running at the final snapshot. This is useful concurrency evidence, but its metadata snapshot was much smaller than the production namespace; it does not validate a full 38.9-million-object checkpoint under sustained production load.

A forced seal of the approximately 6.9 GB active file in a private copy delayed one PUT by **5.85 seconds**. The PUT completed with the expected hash; all status samples succeeded, with a maximum response time of 2.62 ms. Current sealing synchronously rereads the whole segment to compute its footer digest. This creates a tail-latency event even after the index cache is fixed.

Across all **152 primary native load trials**:

- No rejected writes, unknown outcomes, failed reads, or zero-success runs were reported.
- All **4,169 status**, **4,170 metrics**, and **4,172 readiness** probes succeeded, with no missing storage payloads.
- Largest observed response times were 65.32 / 58.59 / 64.19 ms respectively.

These are finite observations. Native probes sample during the offering window; long request drain can continue afterward. The sealing diagnostic additionally sampled status throughout its operation.

## Recommended next changes

1. **Set the large deployment's index cache to 4 GiB first.** Add or update:

   ```toml
   [cache]
   index_mib = 4096
   ```

   Keep one writer lane and the 1 ms gather setting initially. The 2 ms setting that helped on the Mac reduced throughput in this server's fresh-store controls. The configured application budget rises from 1,252 to 5,220 MiB; this is not a whole-process RSS cap. The host had ample available memory, but retain the existing byte-admission budgets and observe memory pressure during real jobs. This configuration requires a controlled restart, which this assessment did not perform on production.

2. **Make Pelagia's upload flow respond to backpressure and partial results.** Expose batch item/byte limits in configuration, test 32–64-item batches, retry only failed/unknown items with bounded jittered backoff, and preserve confirmed results across job retry. Add cooperative pause/lease checks between upload chunks. A smaller internal HTTP batch alone does not make a larger `put_many` call cancellable. Use aggregate producer credits to protect frame reads and prevent excessive queue age as worker count grows.

3. **Remove full-segment hashing from normal write stalls.** Maintain a rolling digest while appending buffered records, with a safe fallback/background strategy after restart. Preserve footer compatibility and recovery ordering. Expose sealing phase, bytes hashed/total, rate, and elapsed time. Test smaller future segment targets against GC pass budgets; reducing the current target can force the existing large active file to seal immediately.

4. **Instrument and streamline the large-index hot path.** Measure write prechecks, publication-time existence/count probes, backend batch commit, cache hits/misses/admission, and LSM stalls separately. Reuse authoritative presence decisions where locking proves them stable; preserve the final multi-lane publication fence and replay/delete/GC count correctness. Bloom filters are already enabled. Fjall's own cache sharding and unpinned metadata structures may amplify small-cache behavior on this high-core host; this needs entry-size/admission evidence before changing library policies. Skerry's `cache.shards` controls the payload cache, not Fjall's cache. See the [index hot-path review](remote-assessment/index-hotpath-review.md).

5. **Stage optional capacity changes and sustained maintenance tests after the cache change.** Four lanes plus 4 GiB cache reached about 15,100 batch objects/s, but the feature changes store capability and unsealed-space behavior. Increasing request capacity to 512 separately improved the fresh-store 64-client batch case from 14,972 to 20,389 objects/s; that setting was not combined with 4 GiB cache in a full-store trial, so do not multiply the gains. Use private full-store tests through restart, rotation, checkpoint catch-up, GC, and client disconnects before applying additional tuning. A realistic soak should include Pelagia/Postgres metadata writes and GPU producers, not only synthetic KV traffic.

Longer term, manage namespace growth with reference-aware application retention and evaluate packing frequently co-accessed tiny payloads. Skerry's GC reclaims deleted data; it cannot infer which indexed objects lost their SQL references. Shared content hashes require careful reference ownership. Before this benchmark, physical-minus-payload bytes were already close to the expected 64-byte-per-record header overhead; full vacuum is not the first response to the throughput problem.

## Evidence and scope

The campaign includes fresh-store scaling, configuration controls, existing-object reads, bounded live writes with cleanup, full-store COW comparisons, larger-budget confirmations, and checkpoint stress. Fifty-eight native/Python pilot, conditioning, and integrity reports are retained separately from the 152 primary load trials. Python pilots exposed a client CPU ceiling and are excluded from capacity claims; timed measurements used the native Rust client with eight Tokio threads. Client-thread controls checked eight versus sixteen threads.

All acknowledged writes retained the deployed durability barriers. These tests do not establish power-loss safety, cold-archive bandwidth, or a production latency SLO. Controller cache protection was not validated. Full-size checkpoint/GC behavior under sustained application traffic remains a follow-up.

The compressed dataset preserves original interrupted sysstat output as well as normalized complete samples; native workload JSON was complete. A two-case orchestration lookup error occurred before load, was corrected, and both controls completed without replacing earlier measurements. Original service PID and activation version were checked at the end. All private case directories and the master copy were removed.

The native harness passed ten targeted Rust tests, strict example Clippy, release compilation, and actual-server external-mode checks. Forty Python tests, formatting, and whitespace checks passed. The only Cargo.lock change reconciles its existing package version with Cargo.toml's 0.4.1.
