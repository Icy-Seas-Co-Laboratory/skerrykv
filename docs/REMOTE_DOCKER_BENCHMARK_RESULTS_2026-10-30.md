# Remote Docker benchmark summary

See the [assessment](REMOTE_DOCKER_ASSESSMENT_2026-10-30.md) and [archived source data](../benchmarks/results/docker-2026-10-30/results.json.gz).

Generated from `/Users/tbkelly/Documents/GitHub/skerrykv/target/remote-docker-20261030/results`. This report preserves raw source JSON and host sidecars, and summarizes repeated runs with medians.

Methods differ between the native Rust harness and Python pilots; no cross-method matched-performance claim is made. Native and Python pilot files are retained as diagnostics and excluded from grouped benchmark summaries. No SLO inference is made.

## Sources

| Source type | Count |
| --- | ---: |
| json files preserved | 248 |
| native http capacity reports | 152 |
| pilot reports diagnostic only | 58 |
| python pilot reports diagnostic only | 5 |
| pilot reports excluded from groups | 58 |
| conditioning diagnostics | 24 |
| integrity check diagnostics | 24 |
| host sidecars | 162 |
| auxiliary json files | 38 |
| invalid json files | 0 |

## Grouped medians

| Category | Scope | Variant | Workload | Payload B | Workers | Client threads | Repeats | Items/s | Request p99 ms | Rejected / unknown | Store limited | Errors | Sources |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: | --- |
| capped-live-vs-fresh | capped-fresh | baseline | batch-put | 4096 | 16 | 8 | 1 | 15177.55 | 316.04 | 0 / 0 | True | 0 | matched-fresh-batch-put-c16.json |
| capped-live-vs-fresh | capped-fresh | baseline | batch-put | 4096 | 4 | 8 | 1 | 11703.26 | 145.13 | 0 / 0 | True | 0 | matched-fresh-batch-put-c4.json |
| capped-live-vs-fresh | capped-fresh | baseline | batch-put | 4096 | 64 | 8 | 1 | 15051.36 | 1082.07 | 0 / 0 | True | 0 | matched-fresh-batch-put-c64.json |
| capped-live-vs-fresh | capped-fresh | baseline | unique-put | 4096 | 16 | 8 | 1 | 3453.08 | 17.34 | 0 / 0 | True | 0 | matched-fresh-unique-put-c16.json |
| capped-live-vs-fresh | capped-fresh | baseline | unique-put | 4096 | 4 | 8 | 1 | 1082.49 | 4.34 | 0 / 0 | True | 0 | matched-fresh-unique-put-c4.json |
| capped-live-vs-fresh | capped-fresh | baseline | unique-put | 4096 | 64 | 8 | 1 | 10290.27 | 22.61 | 0 / 0 | True | 0 | matched-fresh-unique-put-c64.json |
| capped-live-vs-fresh | capped-live | baseline | batch-put | 4096 | 16 | 8 | 1 | 675.65 | 5898.48 | 0 / 0 | False | 0 | live-capped-batch-put-c16.json |
| capped-live-vs-fresh | capped-live | baseline | batch-put | 4096 | 4 | 8 | 1 | 647.95 | 1609.10 | 0 / 0 | False | 0 | live-capped-batch-put-c4.json |
| capped-live-vs-fresh | capped-live | baseline | batch-put | 4096 | 64 | 8 | 1 | 653.09 | 24313.14 | 0 / 0 | False | 0 | live-capped-batch-put-c64.json |
| capped-live-vs-fresh | capped-live | baseline | unique-put | 4096 | 16 | 8 | 1 | 382.57 | 94.09 | 0 / 0 | False | 0 | live-capped-unique-put-c16.json |
| capped-live-vs-fresh | capped-live | baseline | unique-put | 4096 | 4 | 8 | 1 | 277.33 | 51.46 | 0 / 0 | False | 0 | live-capped-unique-put-c4.json |
| capped-live-vs-fresh | capped-live | baseline | unique-put | 4096 | 64 | 8 | 1 | 479.90 | 218.11 | 0 / 0 | False | 0 | live-capped-unique-put-c64.json |
| checkpoint-stress | fresh-maintenance | checkpoint-stress | batch-put | 4096 | 64 | 8 | 1 | 13750.07 | 1536.35 | 0 / 0 | False | 0 | checkpoint-stress-batch-c64-60s.json |
| full-index-tuning | full-index-clone | baseline | batch-put | 4096 | 64 | 8 | 2 | 597.02 | 6983.91 | 0,0 / 0,0 | False,False | 0,0 | full-index-baseline-batch-put-c64-r1.json, full-index-baseline-batch-put-c64-r2.json |
| full-index-tuning | full-index-clone | baseline | unique-put | 4096 | 64 | 8 | 2 | 444.39 | 209.02 | 0,0 / 0,0 | False,False | 0,0 | full-index-baseline-unique-put-c64-r1.json, full-index-baseline-unique-put-c64-r2.json |
| full-index-tuning | full-index-clone | baseline-batch250 | batch-put | 4096 | 64 | 8 | 1 | 605.50 | 26234.52 | 0 / 0 | False | 0 | full-index-baseline-batch250-c64.json |
| full-index-tuning | full-index-clone | baseline-batch32 | batch-put | 4096 | 64 | 8 | 1 | 592.77 | 3719.44 | 0 / 0 | False | 0 | full-index-baseline-batch32-c64.json |
| full-index-tuning | full-index-clone | index4096 | batch-put | 4096 | 64 | 8 | 2 | 11679.42 | 398.81 | 0,0 / 0,0 | True,True | 0,0 | full-index-index4096-batch-put-c64-r1.json, full-index-index4096-batch-put-c64-r2.json |
| full-index-tuning | full-index-clone | index4096 | unique-put | 4096 | 64 | 8 | 2 | 7793.27 | 25.08 | 0,0 / 0,0 | True,True | 0,0 | full-index-index4096-unique-put-c64-r1.json, full-index-index4096-unique-put-c64-r2.json |
| full-index-tuning | full-index-clone | index4096-lanes4 | batch-put | 4096 | 64 | 8 | 2 | 15100.42 | 304.87 | 0,0 / 0,0 | True,True | 0,0 | full-index-index4096-lanes4-batch-put-c64-r1.json, full-index-index4096-lanes4-batch-put-c64-r2.json |
| full-index-tuning | full-index-clone | index4096-lanes4 | unique-put | 4096 | 64 | 8 | 2 | 8802.02 | 19.50 | 0,0 / 0,0 | True,True | 0,0 | full-index-index4096-lanes4-unique-put-c64-r1.json, full-index-index4096-lanes4-unique-put-c64-r2.json |
| full-index-tuning | full-index-clone | lanes4 | batch-put | 4096 | 64 | 8 | 2 | 597.65 | 6869.95 | 0,0 / 0,0 | False,False | 0,0 | full-index-lanes4-batch-put-c64-r1.json, full-index-lanes4-batch-put-c64-r2.json |
| full-index-tuning | full-index-clone | lanes4 | unique-put | 4096 | 64 | 8 | 2 | 500.17 | 228.91 | 0,0 / 0,0 | False,False | 0,0 | full-index-lanes4-unique-put-c64-r1.json, full-index-lanes4-unique-put-c64-r2.json |
| full-index-tuning | full-index-clone | runtime8 | batch-put | 4096 | 64 | 8 | 2 | 597.16 | 6979.12 | 0,0 / 0,0 | False,False | 0,0 | full-index-runtime8-batch-put-c64-r1.json, full-index-runtime8-batch-put-c64-r2.json |
| full-index-tuning | full-index-clone | runtime8 | unique-put | 4096 | 64 | 8 | 2 | 446.43 | 228.86 | 0,0 / 0,0 | False,False | 0,0 | full-index-runtime8-unique-put-c64-r1.json, full-index-runtime8-unique-put-c64-r2.json |
| full-index-tuning | full-index-confirm | index4096 | batch-put | 4096 | 64 | 8 | 1 | 11918.80 | 401.78 | 0 / 0 | False | 0 | full-index-confirm-index4096-batch-put-c64-10s.json |
| full-index-tuning | full-index-confirm | index4096 | unique-put | 4096 | 64 | 8 | 1 | 7708.73 | 26.56 | 0 / 0 | False | 0 | full-index-confirm-index4096-unique-put-c64-25s.json |
| live-existing-reads | live-existing | existing-large | random-get | — | 16 | — | 2 | 1849.66 | 43.51 | 0,0 / 0,0 | False,False | 0,0 | live-existing-large-c16-r1.json, live-existing-large-c16-r2.json |
| live-existing-reads | live-existing | existing-large | random-get | — | 32 | — | 2 | 1579.47 | 68.34 | 0,0 / 0,0 | False,False | 0,0 | live-existing-large-c32-r1.json, live-existing-large-c32-r2.json |
| live-existing-reads | live-existing | existing-large | random-get | — | 4 | — | 2 | 807.26 | 27.51 | 0,0 / 0,0 | False,False | 0,0 | live-existing-large-c4-r1.json, live-existing-large-c4-r2.json |
| live-existing-reads | live-existing | existing-large | random-get | — | 64 | — | 2 | 1607.29 | 81.57 | 0,0 / 0,0 | False,False | 0,0 | live-existing-large-c64-r1.json, live-existing-large-c64-r2.json |
| live-existing-reads | live-existing | existing-large | random-get | — | 8 | — | 2 | 1923.32 | 25.32 | 0,0 / 0,0 | False,False | 0,0 | live-existing-large-c8-r1.json, live-existing-large-c8-r2.json |
| live-existing-reads | live-existing | existing-small | random-get | — | 16 | — | 2 | 4964.10 | 42.78 | 0,0 / 0,0 | False,False | 0,0 | live-existing-small-c16-r1.json, live-existing-small-c16-r2.json |
| live-existing-reads | live-existing | existing-small | random-get | — | 32 | — | 2 | 3729.21 | 48.20 | 0,0 / 0,0 | False,False | 0,0 | live-existing-small-c32-r1.json, live-existing-small-c32-r2.json |
| live-existing-reads | live-existing | existing-small | random-get | — | 4 | — | 2 | 1637.66 | 42.33 | 0,0 / 0,0 | False,False | 0,0 | live-existing-small-c4-r1.json, live-existing-small-c4-r2.json |
| live-existing-reads | live-existing | existing-small | random-get | — | 64 | — | 2 | 3517.99 | 58.90 | 0,0 / 0,0 | False,False | 0,0 | live-existing-small-c64-r1.json, live-existing-small-c64-r2.json |
| live-existing-reads | live-existing | existing-small | random-get | — | 8 | — | 2 | 3174.21 | 42.37 | 0,0 / 0,0 | False,False | 0,0 | live-existing-small-c8-r1.json, live-existing-small-c8-r2.json |
| large-buffer-stream | main | baseline | batch-put | 131072 | 16 | — | 1 | 4607.89 | 114.64 | 0 / 0 | False | 0 | large-batch-put-b131072-c16.json |
| large-buffer-stream | main | baseline | batch-put | 131072 | 4 | — | 1 | 1286.16 | 75.46 | 0 / 0 | False | 0 | large-batch-put-b131072-c4.json |
| large-buffer-stream | main | baseline | batch-put | 131072 | 64 | — | 1 | 5704.46 | 229.33 | 0 / 0 | False | 0 | large-batch-put-b131072-c64.json |
| main-baseline-all5-worker-workloads | main | baseline | batch-put | 4096 | 16 | — | 2 | 15012.95 | 312.72 | 0,0 / 0,0 | False,False | 0,0 | baseline-batch-put-c16-r1.json, baseline-batch-put-c16-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | batch-put | 4096 | 32 | — | 2 | 15065.91 | 574.37 | 0,0 / 0,0 | False,False | 0,0 | baseline-batch-put-c32-r1.json, baseline-batch-put-c32-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | batch-put | 4096 | 4 | — | 2 | 12386.60 | 145.34 | 0,0 / 0,0 | False,False | 0,0 | baseline-batch-put-c4-r1.json, baseline-batch-put-c4-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | batch-put | 4096 | 64 | — | 2 | 14971.56 | 1128.97 | 0,0 / 0,0 | False,False | 0,0 | baseline-batch-put-c64-r1.json, baseline-batch-put-c64-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | batch-put | 4096 | 8 | — | 2 | 15019.04 | 191.77 | 0,0 / 0,0 | False,False | 0,0 | baseline-batch-put-c8-r1.json, baseline-batch-put-c8-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | duplicate-put | 4096 | 16 | — | 2 | 18143.94 | 3.70 | 0,0 / 0,0 | False,False | 0,0 | baseline-duplicate-put-c16-r1.json, baseline-duplicate-put-c16-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | duplicate-put | 4096 | 32 | — | 2 | 17421.96 | 3.92 | 0,0 / 0,0 | False,False | 0,0 | baseline-duplicate-put-c32-r1.json, baseline-duplicate-put-c32-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | duplicate-put | 4096 | 4 | — | 2 | 8424.98 | 1.42 | 0,0 / 0,0 | False,False | 0,0 | baseline-duplicate-put-c4-r1.json, baseline-duplicate-put-c4-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | duplicate-put | 4096 | 64 | — | 2 | 17273.29 | 11.29 | 0,0 / 0,0 | False,False | 0,0 | baseline-duplicate-put-c64-r1.json, baseline-duplicate-put-c64-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | duplicate-put | 4096 | 8 | — | 2 | 14365.11 | 2.33 | 0,0 / 0,0 | False,False | 0,0 | baseline-duplicate-put-c8-r1.json, baseline-duplicate-put-c8-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | mixed | 32768 | 16 | — | 2 | 12685.10 | 5.87 | 0,0 / 0,0 | False,False | 0,0 | baseline-mixed-c16-r1.json, baseline-mixed-c16-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | mixed | 32768 | 32 | — | 2 | 16726.50 | 8.03 | 0,0 / 0,0 | False,False | 0,0 | baseline-mixed-c32-r1.json, baseline-mixed-c32-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | mixed | 32768 | 4 | — | 2 | 3908.63 | 4.73 | 0,0 / 0,0 | False,False | 0,0 | baseline-mixed-c4-r1.json, baseline-mixed-c4-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | mixed | 32768 | 64 | — | 2 | 15133.31 | 16.28 | 0,0 / 0,0 | False,False | 0,0 | baseline-mixed-c64-r1.json, baseline-mixed-c64-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | mixed | 32768 | 8 | — | 2 | 7273.52 | 5.08 | 0,0 / 0,0 | False,False | 0,0 | baseline-mixed-c8-r1.json, baseline-mixed-c8-r2.json |
| large-buffer-stream | main | baseline | random-get | 16777216 | 16 | — | 1 | 160.44 | 128.58 | 0 / 0 | False | 0 | large-random-get-b16777216-c16.json |
| large-buffer-stream | main | baseline | random-get | 16777216 | 4 | — | 1 | 67.23 | 106.57 | 0 / 0 | False | 0 | large-random-get-b16777216-c4.json |
| large-buffer-stream | main | baseline | random-get | 16777216 | 64 | — | 1 | 164.67 | 442.60 | 0 / 0 | False | 0 | large-random-get-b16777216-c64.json |
| main-baseline-all5-worker-workloads | main | baseline | random-get | 32768 | 16 | — | 2 | 14780.74 | 1.38 | 0,0 / 0,0 | False,False | 0,0 | baseline-random-get-c16-r1.json, baseline-random-get-c16-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | random-get | 32768 | 32 | — | 2 | 14039.27 | 6.05 | 0,0 / 0,0 | False,False | 0,0 | baseline-random-get-c32-r1.json, baseline-random-get-c32-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | random-get | 32768 | 4 | — | 2 | 9093.52 | 1.33 | 0,0 / 0,0 | False,False | 0,0 | baseline-random-get-c4-r1.json, baseline-random-get-c4-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | random-get | 32768 | 64 | — | 2 | 12962.99 | 20.79 | 0,0 / 0,0 | False,False | 0,0 | baseline-random-get-c64-r1.json, baseline-random-get-c64-r2.json |
| client-thread-controls | main | baseline | random-get | 32768 | 64 | 16 | 2 | 13374.86 | 10.06 | 0,0 / 0,0 | False,False | 0,0 | client-control-baseline-threads16-r1.json, client-control-baseline-threads16-r2.json |
| client-thread-controls | main | baseline | random-get | 32768 | 64 | 8 | 2 | 13780.44 | 7.22 | 0,0 / 0,0 | False,False | 0,0 | client-control-baseline-threads8-r1.json, client-control-baseline-threads8-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | random-get | 32768 | 8 | — | 2 | 15126.63 | 2.08 | 0,0 / 0,0 | False,False | 0,0 | baseline-random-get-c8-r1.json, baseline-random-get-c8-r2.json |
| large-buffer-stream | main | baseline | unique-put | 16777216 | 16 | — | 1 | 33.95 | 497.52 | 0 / 0 | False | 0 | large-unique-put-b16777216-c16.json |
| large-buffer-stream | main | baseline | unique-put | 16777216 | 4 | — | 1 | 32.02 | 187.87 | 0 / 0 | False | 0 | large-unique-put-b16777216-c4.json |
| large-buffer-stream | main | baseline | unique-put | 16777216 | 64 | — | 1 | 31.22 | 2052.59 | 0 / 0 | False | 0 | large-unique-put-b16777216-c64.json |
| main-baseline-all5-worker-workloads | main | baseline | unique-put | 4096 | 16 | — | 2 | 3436.05 | 14.85 | 0,0 / 0,0 | False,False | 0,0 | baseline-unique-put-c16-r1.json, baseline-unique-put-c16-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | unique-put | 4096 | 32 | — | 2 | 6439.98 | 16.63 | 0,0 / 0,0 | False,False | 0,0 | baseline-unique-put-c32-r1.json, baseline-unique-put-c32-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | unique-put | 4096 | 4 | — | 2 | 1017.40 | 9.94 | 0,0 / 0,0 | False,False | 0,0 | baseline-unique-put-c4-r1.json, baseline-unique-put-c4-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | unique-put | 4096 | 64 | — | 2 | 9568.11 | 16.87 | 0,0 / 0,0 | False,False | 0,0 | baseline-unique-put-c64-r1.json, baseline-unique-put-c64-r2.json |
| main-baseline-all5-worker-workloads | main | baseline | unique-put | 4096 | 8 | — | 2 | 1966.42 | 9.08 | 0,0 / 0,0 | False,False | 0,0 | baseline-unique-put-c8-r1.json, baseline-unique-put-c8-r2.json |
| variant-64-worker-cases | main | combined | batch-put | 4096 | 64 | — | 2 | 20156.60 | 861.45 | 0,0 / 0,0 | False,False | 0,0 | combined-batch-put-c64-r1.json, combined-batch-put-c64-r2.json |
| variant-64-worker-cases | main | combined | unique-put | 4096 | 64 | — | 2 | 8794.06 | 18.46 | 0,0 / 0,0 | False,False | 0,0 | combined-unique-put-c64-r1.json, combined-unique-put-c64-r2.json |
| variant-64-worker-cases | main | delay2 | batch-put | 4096 | 64 | — | 2 | 13358.11 | 1246.60 | 0,0 / 0,0 | False,False | 0,0 | delay2-batch-put-c64-r1.json, delay2-batch-put-c64-r2.json |
| variant-64-worker-cases | main | delay2 | unique-put | 4096 | 64 | — | 2 | 8770.97 | 18.63 | 0,0 / 0,0 | False,False | 0,0 | delay2-unique-put-c64-r1.json, delay2-unique-put-c64-r2.json |
| variant-64-worker-cases | main | lanes2 | batch-put | 4096 | 64 | — | 2 | 17343.70 | 962.51 | 0,0 / 0,0 | False,False | 0,0 | lanes2-batch-put-c64-r1.json, lanes2-batch-put-c64-r2.json |
| variant-64-worker-cases | main | lanes2 | unique-put | 4096 | 64 | — | 2 | 10410.81 | 13.37 | 0,0 / 0,0 | False,False | 0,0 | lanes2-unique-put-c64-r1.json, lanes2-unique-put-c64-r2.json |
| variant-64-worker-cases | main | lanes4 | batch-put | 4096 | 64 | — | 2 | 18496.43 | 909.19 | 0,0 / 0,0 | False,False | 0,0 | lanes4-batch-put-c64-r1.json, lanes4-batch-put-c64-r2.json |
| variant-64-worker-cases | main | lanes4 | unique-put | 4096 | 64 | — | 2 | 10412.22 | 13.14 | 0,0 / 0,0 | False,False | 0,0 | lanes4-unique-put-c64-r1.json, lanes4-unique-put-c64-r2.json |
| variant-64-worker-cases | main | lanes8 | batch-put | 4096 | 64 | — | 2 | 18391.38 | 912.76 | 0,0 / 0,0 | False,False | 0,0 | lanes8-batch-put-c64-r1.json, lanes8-batch-put-c64-r2.json |
| variant-64-worker-cases | main | lanes8 | unique-put | 4096 | 64 | — | 2 | 8864.98 | 16.93 | 0,0 / 0,0 | False,False | 0,0 | lanes8-unique-put-c64-r1.json, lanes8-unique-put-c64-r2.json |
| variant-64-worker-cases | main | requests512 | batch-put | 4096 | 64 | — | 2 | 20388.64 | 847.01 | 0,0 / 0,0 | False,False | 0,0 | requests512-batch-put-c64-r1.json, requests512-batch-put-c64-r2.json |
| variant-64-worker-cases | main | requests512 | unique-put | 4096 | 64 | — | 2 | 9620.85 | 18.89 | 0,0 / 0,0 | False,False | 0,0 | requests512-unique-put-c64-r1.json, requests512-unique-put-c64-r2.json |
| variant-64-worker-cases | main | runtime8 | batch-put | 4096 | 64 | — | 2 | 14854.21 | 1115.97 | 0,0 / 0,0 | False,False | 0,0 | runtime8-batch-put-c64-r1.json, runtime8-batch-put-c64-r2.json |
| client-thread-controls | main | runtime8 | random-get | 32768 | 64 | 16 | 2 | 13615.94 | 10.13 | 0,0 / 0,0 | False,False | 0,0 | client-control-runtime8-threads16-r1.json, client-control-runtime8-threads16-r2.json |
| client-thread-controls | main | runtime8 | random-get | 32768 | 64 | 8 | 2 | 13689.34 | 6.08 | 0,0 / 0,0 | False,False | 0,0 | client-control-runtime8-threads8-r1.json, client-control-runtime8-threads8-r2.json |
| variant-64-worker-cases | main | runtime8 | unique-put | 4096 | 64 | — | 2 | 10033.37 | 16.15 | 0,0 / 0,0 | False,False | 0,0 | runtime8-unique-put-c64-r1.json, runtime8-unique-put-c64-r2.json |

## Per-run evidence

| Source | Case | Category | Items/s | Request p50 / p95 / p99 / max ms | Probe failures / missing storage |
| --- | --- | --- | ---: | --- | --- |
| baseline-batch-put-c16-r1.json | baseline-batch-put-c16-r1 | main-baseline-all5-worker-workloads | 15131.89 | 261.65 / 298.03 / 308.27 / 319.86 | 0 / 0 |
| baseline-batch-put-c16-r2.json | baseline-batch-put-c16-r2 | main-baseline-all5-worker-workloads | 14894.02 | 264.66 / 299.00 / 317.18 / 328.43 | 0 / 0 |
| baseline-batch-put-c32-r1.json | baseline-batch-put-c32-r1 | main-baseline-all5-worker-workloads | 15005.97 | 529.49 / 560.55 / 577.75 / 589.55 | 0 / 0 |
| baseline-batch-put-c32-r2.json | baseline-batch-put-c32-r2 | main-baseline-all5-worker-workloads | 15125.84 | 519.98 / 559.26 / 570.98 / 585.29 | 0 / 0 |
| baseline-batch-put-c4-r1.json | baseline-batch-put-c4-r1 | main-baseline-all5-worker-workloads | 12489.30 | 65.94 / 136.67 / 145.32 / 149.53 | 0 / 0 |
| baseline-batch-put-c4-r2.json | baseline-batch-put-c4-r2 | main-baseline-all5-worker-workloads | 12283.90 | 65.69 / 140.12 / 145.35 / 177.38 | 0 / 0 |
| baseline-batch-put-c64-r1.json | baseline-batch-put-c64-r1 | main-baseline-all5-worker-workloads | 15159.09 | 1043.69 / 1093.35 / 1129.37 / 1169.03 | 0 / 0 |
| baseline-batch-put-c64-r2.json | baseline-batch-put-c64-r2 | main-baseline-all5-worker-workloads | 14784.03 | 1067.02 / 1106.01 / 1128.56 / 1133.03 | 0 / 0 |
| baseline-batch-put-c8-r1.json | baseline-batch-put-c8-r1 | main-baseline-all5-worker-workloads | 15021.57 | 134.30 / 175.29 / 182.37 / 189.58 | 0 / 0 |
| baseline-batch-put-c8-r2.json | baseline-batch-put-c8-r2 | main-baseline-all5-worker-workloads | 15016.52 | 133.01 / 181.75 / 201.16 / 205.19 | 0 / 0 |
| baseline-duplicate-put-c16-r1.json | baseline-duplicate-put-c16-r1 | main-baseline-all5-worker-workloads | 18479.81 | 0.80 / 1.53 / 3.36 / 8.88 | 0 / 0 |
| baseline-duplicate-put-c16-r2.json | baseline-duplicate-put-c16-r2 | main-baseline-all5-worker-workloads | 17808.06 | 0.81 / 1.79 / 4.03 / 7.44 | 0 / 0 |
| baseline-duplicate-put-c32-r1.json | baseline-duplicate-put-c32-r1 | main-baseline-all5-worker-workloads | 17167.10 | 1.79 / 2.16 / 4.36 / 13.59 | 0 / 0 |
| baseline-duplicate-put-c32-r2.json | baseline-duplicate-put-c32-r2 | main-baseline-all5-worker-workloads | 17676.82 | 1.77 / 2.12 / 3.48 / 8.38 | 0 / 0 |
| baseline-duplicate-put-c4-r1.json | baseline-duplicate-put-c4-r1 | main-baseline-all5-worker-workloads | 8709.69 | 0.44 / 0.55 / 0.70 / 5.56 | 0 / 0 |
| baseline-duplicate-put-c4-r2.json | baseline-duplicate-put-c4-r2 | main-baseline-all5-worker-workloads | 8140.27 | 0.43 / 0.58 / 2.13 / 8.06 | 0 / 0 |
| baseline-duplicate-put-c64-r1.json | baseline-duplicate-put-c64-r1 | main-baseline-all5-worker-workloads | 17467.68 | 3.48 / 4.35 / 10.85 / 19.82 | 0 / 0 |
| baseline-duplicate-put-c64-r2.json | baseline-duplicate-put-c64-r2 | main-baseline-all5-worker-workloads | 17078.91 | 3.57 / 4.31 / 11.72 / 20.13 | 0 / 0 |
| baseline-duplicate-put-c8-r1.json | baseline-duplicate-put-c8-r1 | main-baseline-all5-worker-workloads | 13966.25 | 0.49 / 0.79 / 2.56 / 6.15 | 0 / 0 |
| baseline-duplicate-put-c8-r2.json | baseline-duplicate-put-c8-r2 | main-baseline-all5-worker-workloads | 14763.98 | 0.50 / 0.65 / 2.09 / 4.33 | 0 / 0 |
| baseline-mixed-c16-r1.json | baseline-mixed-c16-r1 | main-baseline-all5-worker-workloads | 12766.07 | 0.54 / 4.97 / 5.82 / 15.59 | 0 / 0 |
| baseline-mixed-c16-r2.json | baseline-mixed-c16-r2 | main-baseline-all5-worker-workloads | 12604.13 | 0.53 / 5.02 / 5.92 / 18.98 | 0 / 0 |
| baseline-mixed-c32-r1.json | baseline-mixed-c32-r1 | main-baseline-all5-worker-workloads | 16708.17 | 0.99 / 6.55 / 8.05 / 32.72 | 0 / 0 |
| baseline-mixed-c32-r2.json | baseline-mixed-c32-r2 | main-baseline-all5-worker-workloads | 16744.84 | 0.94 / 6.51 / 8.01 / 28.55 | 0 / 0 |
| baseline-mixed-c4-r1.json | baseline-mixed-c4-r1 | main-baseline-all5-worker-workloads | 3813.81 | 0.45 / 3.69 / 4.85 / 22.68 | 0 / 0 |
| baseline-mixed-c4-r2.json | baseline-mixed-c4-r2 | main-baseline-all5-worker-workloads | 4003.46 | 0.45 / 3.71 / 4.61 / 13.20 | 0 / 0 |
| baseline-mixed-c64-r1.json | baseline-mixed-c64-r1 | main-baseline-all5-worker-workloads | 15235.37 | 3.18 / 8.74 / 16.14 / 37.81 | 0 / 0 |
| baseline-mixed-c64-r2.json | baseline-mixed-c64-r2 | main-baseline-all5-worker-workloads | 15031.25 | 3.31 / 8.75 / 16.42 / 36.66 | 0 / 0 |
| baseline-mixed-c8-r1.json | baseline-mixed-c8-r1 | main-baseline-all5-worker-workloads | 7388.17 | 0.49 / 4.10 / 5.01 / 17.03 | 0 / 0 |
| baseline-mixed-c8-r2.json | baseline-mixed-c8-r2 | main-baseline-all5-worker-workloads | 7158.87 | 0.48 / 4.09 / 5.15 / 17.93 | 0 / 0 |
| baseline-random-get-c16-r1.json | baseline-random-get-c16-r1 | main-baseline-all5-worker-workloads | 14729.04 | 1.08 / 1.28 / 1.39 / 7.31 | 0 / 0 |
| baseline-random-get-c16-r2.json | baseline-random-get-c16-r2 | main-baseline-all5-worker-workloads | 14832.44 | 1.07 / 1.26 / 1.37 / 7.33 | 0 / 0 |
| baseline-random-get-c32-r1.json | baseline-random-get-c32-r1 | main-baseline-all5-worker-workloads | 14393.12 | 2.20 / 2.54 / 2.77 / 14.89 | 0 / 0 |
| baseline-random-get-c32-r2.json | baseline-random-get-c32-r2 | main-baseline-all5-worker-workloads | 13685.43 | 2.21 / 2.61 / 9.34 / 19.16 | 0 / 0 |
| baseline-random-get-c4-r1.json | baseline-random-get-c4-r1 | main-baseline-all5-worker-workloads | 8789.05 | 0.40 / 0.58 / 2.05 / 3.89 | 0 / 0 |
| baseline-random-get-c4-r2.json | baseline-random-get-c4-r2 | main-baseline-all5-worker-workloads | 9397.98 | 0.41 / 0.55 / 0.61 / 2.99 | 0 / 0 |
| baseline-random-get-c64-r1.json | baseline-random-get-c64-r1 | main-baseline-all5-worker-workloads | 12765.36 | 4.54 / 5.46 / 21.19 / 45.19 | 0 / 0 |
| baseline-random-get-c64-r2.json | baseline-random-get-c64-r2 | main-baseline-all5-worker-workloads | 13160.63 | 4.58 / 5.17 / 20.39 / 25.06 | 0 / 0 |
| baseline-random-get-c8-r1.json | baseline-random-get-c8-r1 | main-baseline-all5-worker-workloads | 15436.52 | 0.48 / 0.68 / 1.91 / 5.41 | 0 / 0 |
| baseline-random-get-c8-r2.json | baseline-random-get-c8-r2 | main-baseline-all5-worker-workloads | 14816.75 | 0.48 / 0.71 / 2.26 / 5.14 | 0 / 0 |
| baseline-unique-put-c16-r1.json | baseline-unique-put-c16-r1 | main-baseline-all5-worker-workloads | 3466.27 | 4.48 / 5.85 / 14.61 / 17.98 | 0 / 0 |
| baseline-unique-put-c16-r2.json | baseline-unique-put-c16-r2 | main-baseline-all5-worker-workloads | 3405.83 | 4.49 / 6.45 / 15.08 / 22.22 | 0 / 0 |
| baseline-unique-put-c32-r1.json | baseline-unique-put-c32-r1 | main-baseline-all5-worker-workloads | 6445.73 | 4.54 / 7.95 / 16.59 / 27.50 | 0 / 0 |
| baseline-unique-put-c32-r2.json | baseline-unique-put-c32-r2 | main-baseline-all5-worker-workloads | 6434.22 | 4.53 / 7.70 / 16.67 / 20.88 | 0 / 0 |
| baseline-unique-put-c4-r1.json | baseline-unique-put-c4-r1 | main-baseline-all5-worker-workloads | 1018.53 | 3.75 / 6.29 / 9.86 / 17.45 | 0 / 0 |
| baseline-unique-put-c4-r2.json | baseline-unique-put-c4-r2 | main-baseline-all5-worker-workloads | 1016.27 | 3.76 / 5.17 / 10.01 / 13.99 | 0 / 0 |
| baseline-unique-put-c64-r1.json | baseline-unique-put-c64-r1 | main-baseline-all5-worker-workloads | 9548.26 | 6.93 / 9.29 / 18.98 / 32.08 | 0 / 0 |
| baseline-unique-put-c64-r2.json | baseline-unique-put-c64-r2 | main-baseline-all5-worker-workloads | 9587.97 | 6.97 / 9.83 / 14.76 / 22.39 | 0 / 0 |
| baseline-unique-put-c8-r1.json | baseline-unique-put-c8-r1 | main-baseline-all5-worker-workloads | 1891.38 | 4.05 / 5.04 / 13.59 / 19.87 | 0 / 0 |
| baseline-unique-put-c8-r2.json | baseline-unique-put-c8-r2 | main-baseline-all5-worker-workloads | 2041.47 | 4.05 / 4.37 / 4.57 / 8.99 | 0 / 0 |
| checkpoint-stress-batch-c64-60s.json | checkpoint-stress-batch-c64-60s | checkpoint-stress | 13750.07 | 1147.59 / 1316.36 / 1536.35 / 1634.29 | 0 / 0 |
| client-control-baseline-threads16-r1.json | client-control-baseline-threads16-r1 | client-thread-controls | 13088.60 | 4.64 / 5.36 / 14.16 / 34.44 | 0 / 0 |
| client-control-baseline-threads16-r2.json | client-control-baseline-threads16-r2 | client-thread-controls | 13661.12 | 4.55 / 5.14 / 5.97 / 24.47 | 0 / 0 |
| client-control-baseline-threads8-r1.json | client-control-baseline-threads8-r1 | client-thread-controls | 13648.79 | 4.50 / 5.24 / 9.06 / 26.15 | 0 / 0 |
| client-control-baseline-threads8-r2.json | client-control-baseline-threads8-r2 | client-thread-controls | 13912.09 | 4.59 / 5.13 / 5.38 / 15.72 | 0 / 0 |
| client-control-runtime8-threads16-r1.json | client-control-runtime8-threads16-r1 | client-thread-controls | 13909.13 | 4.44 / 5.07 / 5.61 / 31.89 | 0 / 0 |
| client-control-runtime8-threads16-r2.json | client-control-runtime8-threads16-r2 | client-thread-controls | 13322.75 | 4.52 / 5.24 / 14.65 / 34.22 | 0 / 0 |
| client-control-runtime8-threads8-r1.json | client-control-runtime8-threads8-r1 | client-thread-controls | 13627.48 | 4.55 / 5.13 / 6.70 / 28.24 | 0 / 0 |
| client-control-runtime8-threads8-r2.json | client-control-runtime8-threads8-r2 | client-thread-controls | 13751.20 | 4.63 / 5.14 / 5.46 / 14.00 | 0 / 0 |
| combined-batch-put-c64-r1.json | combined-batch-put-c64-r1 | variant-64-worker-cases | 19972.77 | 782.59 / 842.26 / 873.03 / 903.92 | 0 / 0 |
| combined-batch-put-c64-r2.json | combined-batch-put-c64-r2 | variant-64-worker-cases | 20340.44 | 774.87 / 831.41 / 849.87 / 895.66 | 0 / 0 |
| combined-unique-put-c64-r1.json | combined-unique-put-c64-r1 | variant-64-worker-cases | 8763.55 | 6.71 / 11.62 / 18.95 / 28.00 | 0 / 0 |
| combined-unique-put-c64-r2.json | combined-unique-put-c64-r2 | variant-64-worker-cases | 8824.57 | 6.71 / 11.50 / 17.98 / 30.44 | 0 / 0 |
| delay2-batch-put-c64-r1.json | delay2-batch-put-c64-r1 | variant-64-worker-cases | 13310.34 | 1195.42 / 1250.01 / 1259.59 / 1270.70 | 0 / 0 |
| delay2-batch-put-c64-r2.json | delay2-batch-put-c64-r2 | variant-64-worker-cases | 13405.89 | 1170.36 / 1221.61 / 1233.62 / 1241.69 | 0 / 0 |
| delay2-unique-put-c64-r1.json | delay2-unique-put-c64-r1 | variant-64-worker-cases | 8706.76 | 6.67 / 11.78 / 20.77 / 36.53 | 0 / 0 |
| delay2-unique-put-c64-r2.json | delay2-unique-put-c64-r2 | variant-64-worker-cases | 8835.17 | 6.79 / 11.31 / 16.48 / 23.32 | 0 / 0 |
| full-index-baseline-batch-put-c64-r1.json | full-index-baseline-batch-put-c64-r1 | full-index-tuning | 604.71 | 4897.17 / 6767.37 / 6771.29 / 6771.29 | 0 / 0 |
| full-index-baseline-batch-put-c64-r2.json | full-index-baseline-batch-put-c64-r2 | full-index-tuning | 589.33 | 4926.32 / 6999.71 / 7196.52 / 7196.52 | 0 / 0 |
| full-index-baseline-batch250-c64.json | full-index-baseline-batch250-c64 | full-index-tuning | 605.50 | 25202.26 / 26224.54 / 26234.52 / 26234.52 | 0 / 0 |
| full-index-baseline-batch32-c64.json | full-index-baseline-batch32-c64 | full-index-tuning | 592.77 | 3308.53 / 3647.80 / 3719.44 / 3720.98 | 0 / 0 |
| full-index-baseline-unique-put-c64-r1.json | full-index-baseline-unique-put-c64-r1 | full-index-tuning | 456.58 | 150.31 / 204.37 / 208.37 / 209.10 | 0 / 0 |
| full-index-baseline-unique-put-c64-r2.json | full-index-baseline-unique-put-c64-r2 | full-index-tuning | 432.21 | 158.66 / 202.81 / 209.67 / 225.37 | 0 / 0 |
| full-index-confirm-index4096-batch-put-c64-10s.json | full-index-confirm-index4096-batch-put-c64-10s | full-index-tuning | 11918.80 | 339.91 / 383.44 / 401.78 / 427.65 | 0 / 0 |
| full-index-confirm-index4096-unique-put-c64-25s.json | full-index-confirm-index4096-unique-put-c64-25s | full-index-tuning | 7708.73 | 8.53 / 11.51 / 26.56 / 57.81 | 0 / 0 |
| full-index-index4096-batch-put-c64-r1.json | full-index-index4096-batch-put-c64-r1 | full-index-tuning | 11932.23 | 334.35 / 368.95 / 390.29 / 395.88 | 0 / 0 |
| full-index-index4096-batch-put-c64-r2.json | full-index-index4096-batch-put-c64-r2 | full-index-tuning | 11426.61 | 347.05 / 380.93 / 407.33 / 421.71 | 0 / 0 |
| full-index-index4096-lanes4-batch-put-c64-r1.json | full-index-index4096-lanes4-batch-put-c64-r1 | full-index-tuning | 15266.16 | 257.86 / 289.93 / 303.62 / 323.97 | 0 / 0 |
| full-index-index4096-lanes4-batch-put-c64-r2.json | full-index-index4096-lanes4-batch-put-c64-r2 | full-index-tuning | 14934.68 | 264.02 / 298.06 / 306.11 / 329.89 | 0 / 0 |
| full-index-index4096-lanes4-unique-put-c64-r1.json | full-index-index4096-lanes4-unique-put-c64-r1 | full-index-tuning | 8687.62 | 7.31 / 11.48 / 20.73 / 70.73 | 0 / 0 |
| full-index-index4096-lanes4-unique-put-c64-r2.json | full-index-index4096-lanes4-unique-put-c64-r2 | full-index-tuning | 8916.42 | 7.33 / 11.18 / 18.27 / 35.40 | 0 / 0 |
| full-index-index4096-unique-put-c64-r1.json | full-index-index4096-unique-put-c64-r1 | full-index-tuning | 7624.29 | 8.52 / 12.68 / 25.26 / 43.01 | 0 / 0 |
| full-index-index4096-unique-put-c64-r2.json | full-index-index4096-unique-put-c64-r2 | full-index-tuning | 7962.26 | 8.40 / 10.64 / 24.89 / 33.22 | 0 / 0 |
| full-index-lanes4-batch-put-c64-r1.json | full-index-lanes4-batch-put-c64-r1 | full-index-tuning | 575.92 | 5320.93 / 6855.17 / 7034.87 / 7034.87 | 0 / 0 |
| full-index-lanes4-batch-put-c64-r2.json | full-index-lanes4-batch-put-c64-r2 | full-index-tuning | 619.38 | 4643.76 / 6530.03 / 6705.02 / 6705.02 | 0 / 0 |
| full-index-lanes4-unique-put-c64-r1.json | full-index-lanes4-unique-put-c64-r1 | full-index-tuning | 503.98 | 131.67 / 190.13 / 237.01 / 246.11 | 0 / 0 |
| full-index-lanes4-unique-put-c64-r2.json | full-index-lanes4-unique-put-c64-r2 | full-index-tuning | 496.36 | 129.54 / 202.36 / 220.81 / 237.12 | 0 / 0 |
| full-index-runtime8-batch-put-c64-r1.json | full-index-runtime8-batch-put-c64-r1 | full-index-tuning | 571.25 | 5176.16 / 7153.53 / 7399.16 / 7399.16 | 0 / 0 |
| full-index-runtime8-batch-put-c64-r2.json | full-index-runtime8-batch-put-c64-r2 | full-index-tuning | 623.06 | 4808.91 / 6428.19 / 6559.08 / 6559.08 | 0 / 0 |
| full-index-runtime8-unique-put-c64-r1.json | full-index-runtime8-unique-put-c64-r1 | full-index-tuning | 465.59 | 149.49 / 177.69 / 216.21 / 222.20 | 0 / 0 |
| full-index-runtime8-unique-put-c64-r2.json | full-index-runtime8-unique-put-c64-r2 | full-index-tuning | 427.27 | 159.91 / 210.11 / 241.51 / 243.12 | 0 / 0 |
| lanes2-batch-put-c64-r1.json | lanes2-batch-put-c64-r1 | variant-64-worker-cases | 17040.97 | 929.36 / 972.35 / 980.65 / 985.61 | 0 / 0 |
| lanes2-batch-put-c64-r2.json | lanes2-batch-put-c64-r2 | variant-64-worker-cases | 17646.42 | 903.95 / 936.82 / 944.38 / 961.52 | 0 / 0 |
| lanes2-unique-put-c64-r1.json | lanes2-unique-put-c64-r1 | variant-64-worker-cases | 10408.75 | 6.41 / 9.06 / 13.11 / 22.68 | 0 / 0 |
| lanes2-unique-put-c64-r2.json | lanes2-unique-put-c64-r2 | variant-64-worker-cases | 10412.86 | 6.45 / 8.73 / 13.63 / 27.52 | 0 / 0 |
| lanes4-batch-put-c64-r1.json | lanes4-batch-put-c64-r1 | variant-64-worker-cases | 18516.68 | 849.57 / 899.24 / 905.57 / 911.53 | 0 / 0 |
| lanes4-batch-put-c64-r2.json | lanes4-batch-put-c64-r2 | variant-64-worker-cases | 18476.17 | 867.42 / 900.35 / 912.82 / 916.29 | 0 / 0 |
| lanes4-unique-put-c64-r1.json | lanes4-unique-put-c64-r1 | variant-64-worker-cases | 10320.49 | 6.34 / 9.61 / 15.20 / 30.73 | 0 / 0 |
| lanes4-unique-put-c64-r2.json | lanes4-unique-put-c64-r2 | variant-64-worker-cases | 10503.96 | 6.39 / 8.72 / 11.08 / 17.89 | 0 / 0 |
| lanes8-batch-put-c64-r1.json | lanes8-batch-put-c64-r1 | variant-64-worker-cases | 18283.91 | 872.41 / 912.03 / 917.32 / 938.34 | 0 / 0 |
| lanes8-batch-put-c64-r2.json | lanes8-batch-put-c64-r2 | variant-64-worker-cases | 18498.86 | 861.01 / 897.68 / 908.20 / 916.97 | 0 / 0 |
| lanes8-unique-put-c64-r1.json | lanes8-unique-put-c64-r1 | variant-64-worker-cases | 8795.86 | 6.98 / 12.05 / 17.33 / 28.69 | 0 / 0 |
| lanes8-unique-put-c64-r2.json | lanes8-unique-put-c64-r2 | variant-64-worker-cases | 8934.10 | 6.97 / 11.77 / 16.52 / 21.99 | 0 / 0 |
| large-batch-put-b131072-c16.json | large-batch-put-b131072-c16 | large-buffer-stream | 4607.89 | 58.56 / 95.40 / 114.64 / 128.28 | 0 / 0 |
| large-batch-put-b131072-c4.json | large-batch-put-b131072-c4 | large-buffer-stream | 1286.16 | 56.07 / 62.98 / 75.46 / 82.12 | 0 / 0 |
| large-batch-put-b131072-c64.json | large-batch-put-b131072-c64 | large-buffer-stream | 5704.46 | 175.75 / 214.07 / 229.33 / 252.17 | 0 / 0 |
| large-random-get-b16777216-c16.json | large-random-get-b16777216-c16 | large-buffer-stream | 160.44 | 99.26 / 120.38 / 128.58 / 135.43 | 0 / 0 |
| large-random-get-b16777216-c4.json | large-random-get-b16777216-c4 | large-buffer-stream | 67.23 | 52.35 / 88.38 / 106.57 / 141.21 | 0 / 0 |
| large-random-get-b16777216-c64.json | large-random-get-b16777216-c64 | large-buffer-stream | 164.67 | 386.12 / 428.02 / 442.60 / 471.41 | 0 / 0 |
| large-unique-put-b16777216-c16.json | large-unique-put-b16777216-c16 | large-buffer-stream | 33.95 | 466.94 / 494.23 / 497.52 / 499.65 | 0 / 0 |
| large-unique-put-b16777216-c4.json | large-unique-put-b16777216-c4 | large-buffer-stream | 32.02 | 124.86 / 143.37 / 187.87 / 188.33 | 0 / 0 |
| large-unique-put-b16777216-c64.json | large-unique-put-b16777216-c64 | large-buffer-stream | 31.22 | 1876.28 / 2015.52 / 2052.59 / 2059.97 | 0 / 0 |
| live-capped-batch-put-c16.json | live-capped-batch-put-c16 | capped-live-vs-fresh | 675.65 | 5740.31 / 5898.48 / 5898.48 / 5898.48 | 0 / 0 |
| live-capped-batch-put-c4.json | live-capped-batch-put-c4 | capped-live-vs-fresh | 647.95 | 1548.22 / 1609.10 / 1609.10 / 1609.10 | 0 / 0 |
| live-capped-batch-put-c64.json | live-capped-batch-put-c64 | capped-live-vs-fresh | 653.09 | 23275.25 / 24297.30 / 24313.14 / 24313.14 | 0 / 0 |
| live-capped-unique-put-c16.json | live-capped-unique-put-c16 | capped-live-vs-fresh | 382.57 | 39.80 / 71.63 / 94.09 / 112.93 | 0 / 0 |
| live-capped-unique-put-c4.json | live-capped-unique-put-c4 | capped-live-vs-fresh | 277.33 | 12.93 / 27.41 / 51.46 / 60.84 | 0 / 0 |
| live-capped-unique-put-c64.json | live-capped-unique-put-c64 | capped-live-vs-fresh | 479.90 | 146.01 / 193.96 / 218.11 / 219.93 | 0 / 0 |
| live-existing-large-c16-r1.json | live-existing-large-c16-r1 | live-existing-reads | 2054.28 | 7.19 / 15.71 / 42.20 / 68.77 | 0 / 0 |
| live-existing-large-c16-r2.json | live-existing-large-c16-r2 | live-existing-reads | 1645.04 | 8.80 / 16.62 / 44.82 / 78.90 | 0 / 0 |
| live-existing-large-c32-r1.json | live-existing-large-c32-r1 | live-existing-reads | 1611.28 | 15.84 / 47.99 / 71.57 / 93.89 | 0 / 0 |
| live-existing-large-c32-r2.json | live-existing-large-c32-r2 | live-existing-reads | 1547.66 | 18.50 / 37.27 / 65.10 / 101.18 | 0 / 0 |
| live-existing-large-c4-r1.json | live-existing-large-c4-r1 | live-existing-reads | 495.73 | 7.27 / 12.63 / 37.99 / 57.70 | 0 / 0 |
| live-existing-large-c4-r2.json | live-existing-large-c4-r2 | live-existing-reads | 1118.78 | 2.61 / 8.00 / 17.02 / 54.04 | 0 / 0 |
| live-existing-large-c64-r1.json | live-existing-large-c64-r1 | live-existing-reads | 1578.61 | 36.94 / 77.11 / 85.17 / 122.73 | 0 / 0 |
| live-existing-large-c64-r2.json | live-existing-large-c64-r2 | live-existing-reads | 1635.97 | 37.81 / 49.39 / 77.98 / 113.52 | 0 / 0 |
| live-existing-large-c8-r1.json | live-existing-large-c8-r1 | live-existing-reads | 1876.86 | 2.83 / 10.20 / 26.47 / 55.96 | 0 / 0 |
| live-existing-large-c8-r2.json | live-existing-large-c8-r2 | live-existing-reads | 1969.77 | 2.85 / 9.29 / 24.18 / 54.01 | 0 / 0 |
| live-existing-small-c16-r1.json | live-existing-small-c16-r1 | live-existing-reads | 5053.70 | 1.38 / 10.21 / 42.64 / 67.42 | 0 / 0 |
| live-existing-small-c16-r2.json | live-existing-small-c16-r2 | live-existing-reads | 4874.49 | 1.43 / 9.97 / 42.91 / 76.18 | 0 / 0 |
| live-existing-small-c32-r1.json | live-existing-small-c32-r1 | live-existing-reads | 3715.64 | 7.14 / 18.07 / 48.28 / 90.58 | 0 / 0 |
| live-existing-small-c32-r2.json | live-existing-small-c32-r2 | live-existing-reads | 3742.78 | 6.85 / 18.70 / 48.13 / 82.88 | 0 / 0 |
| live-existing-small-c4-r1.json | live-existing-small-c4-r1 | live-existing-reads | 1611.15 | 1.26 / 5.64 / 42.33 / 56.20 | 0 / 0 |
| live-existing-small-c4-r2.json | live-existing-small-c4-r2 | live-existing-reads | 1664.16 | 1.23 / 5.61 / 42.34 / 51.96 | 0 / 0 |
| live-existing-small-c64-r1.json | live-existing-small-c64-r1 | live-existing-reads | 3618.69 | 15.70 / 29.35 / 58.06 / 113.89 | 0 / 0 |
| live-existing-small-c64-r2.json | live-existing-small-c64-r2 | live-existing-reads | 3417.28 | 16.07 / 42.51 / 59.74 / 101.98 | 0 / 0 |
| live-existing-small-c8-r1.json | live-existing-small-c8-r1 | live-existing-reads | 3237.13 | 1.21 / 6.00 / 42.39 / 69.79 | 0 / 0 |
| live-existing-small-c8-r2.json | live-existing-small-c8-r2 | live-existing-reads | 3111.29 | 1.27 / 6.39 / 42.35 / 69.17 | 0 / 0 |
| matched-fresh-batch-put-c16.json | matched-fresh-batch-put-c16 | capped-live-vs-fresh | 15177.55 | 250.50 / 288.07 / 316.04 / 316.04 | 0 / 0 |
| matched-fresh-batch-put-c4.json | matched-fresh-batch-put-c4 | capped-live-vs-fresh | 11703.26 | 84.21 / 136.64 / 145.13 / 145.13 | 0 / 0 |
| matched-fresh-batch-put-c64.json | matched-fresh-batch-put-c64 | capped-live-vs-fresh | 15051.36 | 988.71 / 1066.48 / 1082.07 / 1114.97 | 0 / 0 |
| matched-fresh-unique-put-c16.json | matched-fresh-unique-put-c16 | capped-live-vs-fresh | 3453.08 | 4.46 / 5.20 / 17.34 / 21.56 | 0 / 0 |
| matched-fresh-unique-put-c4.json | matched-fresh-unique-put-c4 | capped-live-vs-fresh | 1082.49 | 3.77 / 4.07 / 4.34 / 9.81 | 0 / 0 |
| matched-fresh-unique-put-c64.json | matched-fresh-unique-put-c64 | capped-live-vs-fresh | 10290.27 | 6.12 / 12.24 / 22.61 / 23.78 | 0 / 0 |
| requests512-batch-put-c64-r1.json | requests512-batch-put-c64-r1 | variant-64-worker-cases | 20147.96 | 788.41 / 840.44 / 857.53 / 876.19 | 0 / 0 |
| requests512-batch-put-c64-r2.json | requests512-batch-put-c64-r2 | variant-64-worker-cases | 20629.32 | 767.50 / 812.08 / 836.49 / 861.03 | 0 / 0 |
| requests512-unique-put-c64-r1.json | requests512-unique-put-c64-r1 | variant-64-worker-cases | 9689.18 | 6.81 / 9.53 / 18.95 / 30.82 | 0 / 0 |
| requests512-unique-put-c64-r2.json | requests512-unique-put-c64-r2 | variant-64-worker-cases | 9552.52 | 6.91 / 9.65 / 18.84 / 27.78 | 0 / 0 |
| runtime8-batch-put-c64-r1.json | runtime8-batch-put-c64-r1 | variant-64-worker-cases | 14732.77 | 1064.46 / 1097.44 / 1114.89 / 1135.57 | 0 / 0 |
| runtime8-batch-put-c64-r2.json | runtime8-batch-put-c64-r2 | variant-64-worker-cases | 14975.64 | 1054.58 / 1094.68 / 1117.04 / 1128.86 | 0 / 0 |
| runtime8-unique-put-c64-r1.json | runtime8-unique-put-c64-r1 | variant-64-worker-cases | 10311.83 | 6.71 / 8.18 / 10.27 / 21.10 | 0 / 0 |
| runtime8-unique-put-c64-r2.json | runtime8-unique-put-c64-r2 | variant-64-worker-cases | 9754.92 | 6.66 / 9.11 / 22.02 / 45.52 | 0 / 0 |

## Matched live capped versus fresh cases

Matched only on workload, payload, workers, and client threads. Rates are medians within each side; no row is emitted unless both sides exist.

| Workload | Payload B | Workers | Client threads | Capped items/s | Fresh items/s | Capped change % | Sources |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| batch-put | 4096 | 16 | 8 | 675.65 | 15177.55 | -95.55 | capped: live-capped-batch-put-c16.json; fresh: matched-fresh-batch-put-c16.json |
| batch-put | 4096 | 4 | 8 | 647.95 | 11703.26 | -94.46 | capped: live-capped-batch-put-c4.json; fresh: matched-fresh-batch-put-c4.json |
| batch-put | 4096 | 64 | 8 | 653.09 | 15051.36 | -95.66 | capped: live-capped-batch-put-c64.json; fresh: matched-fresh-batch-put-c64.json |
| unique-put | 4096 | 16 | 8 | 382.57 | 3453.08 | -88.92 | capped: live-capped-unique-put-c16.json; fresh: matched-fresh-unique-put-c16.json |
| unique-put | 4096 | 4 | 8 | 277.33 | 1082.49 | -74.38 | capped: live-capped-unique-put-c4.json; fresh: matched-fresh-unique-put-c4.json |
| unique-put | 4096 | 64 | 8 | 479.90 | 10290.27 | -95.34 | capped: live-capped-unique-put-c64.json; fresh: matched-fresh-unique-put-c64.json |

## Logical counter deltas

Per-run values are calculated from before/after status snapshots; missing fields remain null.

| Source | Data sync ms/call | Journal ms/call | Witness ms/call | Index apply ms/publication | Index persist ms/call | Records/data sync | Writer queue wait ms/completed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline-batch-put-c16-r1.json | 0.63 | 0.28 | 0.18 | 1.11 | 0.27 | 119.47 | 23.36 |
| baseline-batch-put-c16-r2.json | 0.66 | 0.29 | 0.19 | 1.14 | 0.28 | 120.89 | 24.06 |
| baseline-batch-put-c32-r1.json | 0.65 | 0.28 | 0.19 | 1.12 | 0.28 | 119.08 | 57.19 |
| baseline-batch-put-c32-r2.json | 0.65 | 0.28 | 0.18 | 1.12 | 0.28 | 120.15 | 56.55 |
| baseline-batch-put-c4-r1.json | 0.53 | 0.29 | 0.20 | 0.71 | 0.29 | 76.92 | 1.97 |
| baseline-batch-put-c4-r2.json | 0.54 | 0.28 | 0.20 | 0.71 | 0.29 | 75.79 | 1.97 |
| baseline-batch-put-c64-r1.json | 0.64 | 0.28 | 0.18 | 1.11 | 0.27 | 118.76 | 116.99 |
| baseline-batch-put-c64-r2.json | 0.66 | 0.29 | 0.19 | 1.15 | 0.30 | 120.22 | 120.85 |
| baseline-batch-put-c8-r1.json | 0.62 | 0.28 | 0.18 | 1.02 | 0.28 | 110.71 | 5.93 |
| baseline-batch-put-c8-r2.json | 0.63 | 0.29 | 0.19 | 1.04 | 0.29 | 109.76 | 5.79 |
| baseline-duplicate-put-c16-r1.json | — | — | — | — | — | — | 1.38 |
| baseline-duplicate-put-c16-r2.json | — | — | — | — | — | — | 1.38 |
| baseline-duplicate-put-c32-r1.json | — | — | — | — | — | — | 2.46 |
| baseline-duplicate-put-c32-r2.json | — | — | — | — | — | — | 2.41 |
| baseline-duplicate-put-c4-r1.json | — | — | — | — | — | — | 1.59 |
| baseline-duplicate-put-c4-r2.json | — | — | — | — | — | — | 1.65 |
| baseline-duplicate-put-c64-r1.json | — | — | — | — | — | — | 4.23 |
| baseline-duplicate-put-c64-r2.json | — | — | — | — | — | — | 4.27 |
| baseline-duplicate-put-c8-r1.json | — | — | — | — | — | — | 1.38 |
| baseline-duplicate-put-c8-r2.json | — | — | — | — | — | — | 1.39 |
| baseline-mixed-c16-r1.json | 0.45 | 0.22 | 0.18 | 0.12 | 0.19 | 7.60 | 1.56 |
| baseline-mixed-c16-r2.json | 0.47 | 0.22 | 0.18 | 0.12 | 0.19 | 7.66 | 1.58 |
| baseline-mixed-c32-r1.json | 0.57 | 0.27 | 0.20 | 0.17 | 0.22 | 11.83 | 2.44 |
| baseline-mixed-c32-r2.json | 0.56 | 0.27 | 0.20 | 0.17 | 0.22 | 11.84 | 2.41 |
| baseline-mixed-c4-r1.json | 0.31 | 0.18 | 0.17 | 0.06 | 0.16 | 2.38 | 1.37 |
| baseline-mixed-c4-r2.json | 0.28 | 0.16 | 0.16 | 0.06 | 0.15 | 2.42 | 1.35 |
| baseline-mixed-c64-r1.json | 0.54 | 0.24 | 0.20 | 0.16 | 0.22 | 10.48 | 4.57 |
| baseline-mixed-c64-r2.json | 0.52 | 0.25 | 0.19 | 0.14 | 0.22 | 10.05 | 4.61 |
| baseline-mixed-c8-r1.json | 0.35 | 0.19 | 0.17 | 0.08 | 0.17 | 4.10 | 1.35 |
| baseline-mixed-c8-r2.json | 0.37 | 0.20 | 0.18 | 0.08 | 0.18 | 4.08 | 1.37 |
| baseline-random-get-c16-r1.json | — | — | — | — | — | — | — |
| baseline-random-get-c16-r2.json | — | — | — | — | — | — | — |
| baseline-random-get-c32-r1.json | — | — | — | — | — | — | — |
| baseline-random-get-c32-r2.json | — | — | — | — | — | — | — |
| baseline-random-get-c4-r1.json | — | — | — | — | — | — | — |
| baseline-random-get-c4-r2.json | — | — | — | — | — | — | — |
| baseline-random-get-c64-r1.json | — | — | — | — | — | — | — |
| baseline-random-get-c64-r2.json | — | — | — | — | — | — | — |
| baseline-random-get-c8-r1.json | — | — | — | — | — | — | — |
| baseline-random-get-c8-r2.json | — | — | — | — | — | — | — |
| baseline-unique-put-c16-r1.json | 0.37 | 0.27 | 0.19 | 0.18 | 0.22 | 15.38 | 1.99 |
| baseline-unique-put-c16-r2.json | 0.39 | 0.28 | 0.20 | 0.18 | 0.23 | 15.25 | 1.98 |
| baseline-unique-put-c32-r1.json | 0.41 | 0.26 | 0.19 | 0.28 | 0.26 | 25.78 | 1.54 |
| baseline-unique-put-c32-r2.json | 0.40 | 0.28 | 0.19 | 0.28 | 0.26 | 25.88 | 1.54 |
| baseline-unique-put-c4-r1.json | 0.29 | 0.21 | 0.18 | 0.08 | 0.18 | 3.97 | 2.04 |
| baseline-unique-put-c4-r2.json | 0.30 | 0.20 | 0.18 | 0.08 | 0.18 | 3.99 | 2.03 |
| baseline-unique-put-c64-r1.json | 0.45 | 0.27 | 0.19 | 0.41 | 0.26 | 37.94 | 2.25 |
| baseline-unique-put-c64-r2.json | 0.44 | 0.27 | 0.19 | 0.40 | 0.26 | 37.82 | 2.36 |
| baseline-unique-put-c8-r1.json | 0.35 | 0.24 | 0.19 | 0.12 | 0.20 | 7.76 | 2.04 |
| baseline-unique-put-c8-r2.json | 0.29 | 0.21 | 0.17 | 0.10 | 0.18 | 8.00 | 1.94 |
| checkpoint-stress-batch-c64-60s.json | 0.65 | 0.28 | 0.19 | 1.43 | 0.32 | 118.85 | 136.00 |
| client-control-baseline-threads16-r1.json | — | — | — | — | — | — | — |
| client-control-baseline-threads16-r2.json | — | — | — | — | — | — | — |
| client-control-baseline-threads8-r1.json | — | — | — | — | — | — | — |
| client-control-baseline-threads8-r2.json | — | — | — | — | — | — | — |
| client-control-runtime8-threads16-r1.json | — | — | — | — | — | — | — |
| client-control-runtime8-threads16-r2.json | — | — | — | — | — | — | — |
| client-control-runtime8-threads8-r1.json | — | — | — | — | — | — | — |
| client-control-runtime8-threads8-r2.json | — | — | — | — | — | — | — |
| combined-batch-put-c64-r1.json | 1.15 | 0.31 | 0.19 | 3.04 | 0.32 | 327.89 | 73.18 |
| combined-batch-put-c64-r2.json | 1.12 | 0.29 | 0.18 | 2.87 | 0.29 | 322.44 | 71.60 |
| combined-unique-put-c64-r1.json | 0.52 | 0.29 | 0.19 | 0.56 | 0.28 | 55.11 | 2.09 |
| combined-unique-put-c64-r2.json | 0.50 | 0.28 | 0.19 | 0.55 | 0.28 | 54.97 | 2.10 |
| delay2-batch-put-c64-r1.json | 0.66 | 0.29 | 0.19 | 1.18 | 0.27 | 125.80 | 133.19 |
| delay2-batch-put-c64-r2.json | 0.67 | 0.29 | 0.19 | 1.20 | 0.28 | 126.78 | 133.93 |
| delay2-unique-put-c64-r1.json | 0.50 | 0.28 | 0.19 | 0.55 | 0.28 | 54.23 | 2.16 |
| delay2-unique-put-c64-r2.json | 0.50 | 0.27 | 0.18 | 0.54 | 0.27 | 55.47 | 2.14 |
| full-index-baseline-batch-put-c64-r1.json | 0.57 | 0.23 | 0.14 | 48.71 | 0.35 | 112.30 | 2325.50 |
| full-index-baseline-batch-put-c64-r2.json | 0.59 | 0.21 | 0.13 | 51.28 | 0.29 | 117.33 | 2382.69 |
| full-index-baseline-batch250-c64.json | 0.57 | 0.22 | 0.14 | 47.61 | 0.29 | 112.68 | 2934.93 |
| full-index-baseline-batch32-c64.json | 0.60 | 0.21 | 0.14 | 52.91 | 0.30 | 116.57 | 2527.47 |
| full-index-baseline-unique-put-c64-r1.json | 0.47 | 0.26 | 0.17 | 21.17 | 0.29 | 36.19 | 40.62 |
| full-index-baseline-unique-put-c64-r2.json | 0.50 | 0.25 | 0.17 | 22.37 | 0.33 | 35.35 | 53.89 |
| full-index-confirm-index4096-batch-put-c64-10s.json | 0.75 | 0.33 | 0.19 | 1.63 | 0.35 | 123.55 | 155.74 |
| full-index-confirm-index4096-unique-put-c64-25s.json | 0.49 | 0.31 | 0.19 | 0.58 | 0.31 | 37.53 | 2.88 |
| full-index-index4096-batch-put-c64-r1.json | 0.75 | 0.31 | 0.20 | 1.62 | 0.34 | 122.03 | 148.48 |
| full-index-index4096-batch-put-c64-r2.json | 0.78 | 0.34 | 0.20 | 1.63 | 0.34 | 122.49 | 156.18 |
| full-index-index4096-lanes4-batch-put-c64-r1.json | 0.41 | 0.35 | 0.18 | 1.43 | 0.30 | 29.20 | 113.65 |
| full-index-index4096-lanes4-batch-put-c64-r2.json | 0.45 | 0.35 | 0.19 | 1.52 | 0.33 | 29.62 | 116.65 |
| full-index-index4096-lanes4-unique-put-c64-r1.json | 0.38 | 0.32 | 0.19 | 0.55 | 0.31 | 9.42 | 2.64 |
| full-index-index4096-lanes4-unique-put-c64-r2.json | 0.36 | 0.34 | 0.18 | 0.55 | 0.30 | 9.53 | 2.62 |
| full-index-index4096-unique-put-c64-r1.json | 0.50 | 0.32 | 0.19 | 0.57 | 0.32 | 37.88 | 2.92 |
| full-index-index4096-unique-put-c64-r2.json | 0.50 | 0.30 | 0.19 | 0.54 | 0.31 | 37.75 | 2.68 |
| full-index-lanes4-batch-put-c64-r1.json | 0.44 | 0.34 | 0.18 | 35.42 | 0.38 | 25.32 | 2398.24 |
| full-index-lanes4-batch-put-c64-r2.json | 0.41 | 0.36 | 0.18 | 31.23 | 0.32 | 25.49 | 2264.11 |
| full-index-lanes4-unique-put-c64-r1.json | 0.34 | 0.35 | 0.19 | 22.52 | 0.32 | 9.06 | 45.48 |
| full-index-lanes4-unique-put-c64-r2.json | 0.37 | 0.35 | 0.19 | 22.32 | 0.35 | 9.06 | 47.48 |
| full-index-runtime8-batch-put-c64-r1.json | 0.63 | 0.23 | 0.15 | 59.18 | 0.29 | 121.19 | 2415.77 |
| full-index-runtime8-batch-put-c64-r2.json | 0.56 | 0.22 | 0.13 | 43.14 | 0.28 | 104.42 | 2253.09 |
| full-index-runtime8-unique-put-c64-r1.json | 0.48 | 0.26 | 0.17 | 21.33 | 0.30 | 36.35 | 48.97 |
| full-index-runtime8-unique-put-c64-r2.json | 0.48 | 0.25 | 0.17 | 24.11 | 0.32 | 36.75 | 45.90 |
| lanes2-batch-put-c64-r1.json | 0.51 | 0.28 | 0.18 | 1.12 | 0.28 | 58.75 | 104.98 |
| lanes2-batch-put-c64-r2.json | 0.50 | 0.28 | 0.18 | 1.09 | 0.27 | 58.19 | 101.37 |
| lanes2-unique-put-c64-r1.json | 0.38 | 0.27 | 0.17 | 0.39 | 0.24 | 18.95 | 2.12 |
| lanes2-unique-put-c64-r2.json | 0.39 | 0.27 | 0.18 | 0.39 | 0.25 | 19.06 | 2.14 |
| lanes4-batch-put-c64-r1.json | 0.42 | 0.27 | 0.18 | 1.07 | 0.26 | 28.22 | 96.29 |
| lanes4-batch-put-c64-r2.json | 0.43 | 0.27 | 0.18 | 1.07 | 0.27 | 28.13 | 96.73 |
| lanes4-unique-put-c64-r1.json | 0.38 | 0.27 | 0.18 | 0.41 | 0.25 | 9.52 | 2.21 |
| lanes4-unique-put-c64-r2.json | 0.37 | 0.26 | 0.17 | 0.40 | 0.25 | 9.55 | 2.17 |
| lanes8-batch-put-c64-r1.json | 0.43 | 0.28 | 0.17 | 1.07 | 0.27 | 14.25 | 98.00 |
| lanes8-batch-put-c64-r2.json | 0.41 | 0.27 | 0.17 | 1.07 | 0.27 | 14.27 | 96.87 |
| lanes8-unique-put-c64-r1.json | 0.40 | 0.27 | 0.17 | 0.42 | 0.26 | 4.90 | 2.68 |
| lanes8-unique-put-c64-r2.json | 0.39 | 0.27 | 0.17 | 0.44 | 0.25 | 4.94 | 2.65 |
| large-batch-put-b131072-c16.json | 2.51 | 0.27 | 0.19 | 0.49 | 0.25 | 50.31 | 6.79 |
| large-batch-put-b131072-c4.json | 0.76 | 0.22 | 0.18 | 0.12 | 0.20 | 10.06 | 2.23 |
| large-batch-put-b131072-c64.json | 5.23 | 0.30 | 0.20 | 1.10 | 0.35 | 120.69 | 105.19 |
| large-random-get-b16777216-c16.json | — | — | — | — | — | — | — |
| large-random-get-b16777216-c4.json | — | — | — | — | — | — | — |
| large-random-get-b16777216-c64.json | — | — | — | — | — | — | — |
| large-unique-put-b16777216-c16.json | 7.67 | 0.29 | 0.19 | 0.07 | 0.21 | 0.00 | 26.37 |
| large-unique-put-b16777216-c4.json | 5.56 | 0.28 | 0.23 | 0.07 | 0.23 | 0.00 | 24.05 |
| large-unique-put-b16777216-c64.json | 6.27 | 0.31 | 0.24 | 0.08 | 0.24 | 0.00 | 24.82 |
| live-capped-batch-put-c16.json | 0.52 | 0.19 | 0.13 | 50.38 | 0.34 | 117.65 | 530.79 |
| live-capped-batch-put-c4.json | 0.48 | 0.18 | 0.13 | 40.15 | 0.33 | 100.00 | 19.87 |
| live-capped-batch-put-c64.json | 0.55 | 0.20 | 0.13 | 49.47 | 0.32 | 118.52 | 2708.74 |
| live-capped-unique-put-c16.json | 0.37 | 0.23 | 0.17 | 11.80 | 0.34 | 15.70 | 2.35 |
| live-capped-unique-put-c4.json | 0.35 | 0.21 | 0.18 | 3.33 | 0.24 | 3.91 | 2.24 |
| live-capped-unique-put-c64.json | 0.39 | 0.21 | 0.15 | 23.07 | 0.31 | 38.59 | 48.11 |
| live-existing-large-c16-r1.json | — | — | — | — | — | — | — |
| live-existing-large-c16-r2.json | — | — | — | — | — | — | — |
| live-existing-large-c32-r1.json | — | — | — | — | — | — | — |
| live-existing-large-c32-r2.json | — | — | — | — | — | — | — |
| live-existing-large-c4-r1.json | — | — | — | — | — | — | — |
| live-existing-large-c4-r2.json | — | — | — | — | — | — | — |
| live-existing-large-c64-r1.json | — | — | — | — | — | — | — |
| live-existing-large-c64-r2.json | — | — | — | — | — | — | — |
| live-existing-large-c8-r1.json | — | — | — | — | — | — | — |
| live-existing-large-c8-r2.json | — | — | — | — | — | — | — |
| live-existing-small-c16-r1.json | — | — | — | — | — | — | — |
| live-existing-small-c16-r2.json | — | — | — | — | — | — | — |
| live-existing-small-c32-r1.json | — | — | — | — | — | — | — |
| live-existing-small-c32-r2.json | — | — | — | — | — | — | — |
| live-existing-small-c4-r1.json | — | — | — | — | — | — | — |
| live-existing-small-c4-r2.json | — | — | — | — | — | — | — |
| live-existing-small-c64-r1.json | — | — | — | — | — | — | — |
| live-existing-small-c64-r2.json | — | — | — | — | — | — | — |
| live-existing-small-c8-r1.json | — | — | — | — | — | — | — |
| live-existing-small-c8-r2.json | — | — | — | — | — | — | — |
| matched-fresh-batch-put-c16.json | 0.64 | 0.28 | 0.19 | 0.92 | 0.27 | 115.25 | 22.29 |
| matched-fresh-batch-put-c4.json | 0.53 | 0.29 | 0.20 | 0.58 | 0.28 | 70.04 | 1.97 |
| matched-fresh-batch-put-c64.json | 0.66 | 0.28 | 0.19 | 1.04 | 0.28 | 118.23 | 110.08 |
| matched-fresh-unique-put-c16.json | 0.40 | 0.28 | 0.20 | 0.16 | 0.24 | 15.57 | 1.98 |
| matched-fresh-unique-put-c4.json | 0.26 | 0.18 | 0.16 | 0.07 | 0.16 | 4.00 | 2.03 |
| matched-fresh-unique-put-c64.json | 0.44 | 0.26 | 0.18 | 0.31 | 0.24 | 39.00 | 2.24 |
| requests512-batch-put-c64-r1.json | 1.07 | 0.31 | 0.19 | 2.68 | 0.31 | 291.34 | 75.20 |
| requests512-batch-put-c64-r2.json | 1.06 | 0.29 | 0.18 | 2.69 | 0.30 | 294.81 | 73.29 |
| requests512-unique-put-c64-r1.json | 0.44 | 0.26 | 0.19 | 0.39 | 0.26 | 37.61 | 2.28 |
| requests512-unique-put-c64-r2.json | 0.44 | 0.26 | 0.18 | 0.39 | 0.25 | 37.75 | 2.24 |
| runtime8-batch-put-c64-r1.json | 0.61 | 0.27 | 0.18 | 1.02 | 0.27 | 106.08 | 120.41 |
| runtime8-batch-put-c64-r2.json | 0.65 | 0.27 | 0.18 | 1.14 | 0.28 | 120.65 | 118.22 |
| runtime8-unique-put-c64-r1.json | 0.41 | 0.26 | 0.17 | 0.36 | 0.25 | 38.28 | 2.17 |
| runtime8-unique-put-c64-r2.json | 0.44 | 0.26 | 0.19 | 0.39 | 0.25 | 38.01 | 2.27 |

## Interpretation limits

Counters are logical service measurements, not physical-device telemetry. Grouped rows report medians across repeats and retain each repeat in the JSON source records. Probes and server-side limited/error outcomes are reported explicitly. Capacity/store-limited cases are not presented as clean throughput results.
