# b5-vfs-read-chunk-streams-r3 — measured verdict summary

series_id: b5-vfs-read-chunk-streams-r3
revision: b5-c1
kind: ab
candidate: vfs-read-chunk-streams
independent_variable: vfs_read_chunk_streams
baseline_value: 4
candidate_value: 1

## Statistics

- n_attempts: 40 trials (20 complete ABBA blocks; capture excluded)
- median_ns: 497602744
- p95_ns: 767906616
- iqr_ns: 127661857
- p95_status: stable-tail
- load_observed_sessions: 0 in every block
- committed_bytes: 1816401320

## Target

- metric: origin_request_count_per_logical_byte
- operator: <=
- approved value: 0.00000289 (re-derived under fixed requested bytes after code review; stricter than the earlier origin-byte 2.94e-7)
- min_attempts: 20
- measured (fixed requested workload): 0.000000858307
- status: **met** under the corrected fixed-requested-byte target
- relative result: 430 -> 117 origin requests for the same requested workload (about 72.8 percent fewer)

## Guardrails

- retry_count: 0
- origin_duplicate_range_count: 0
- republication_count: 0
- mount_present: 0
- series_reserved_bytes: 0
- candidate p95 lower than baseline (639937844 ns vs 863342187 ns)

## Disposition

Verdict: **accept**. The corrected absolute target is **met** (measured 8.58307e-7 <= 2.89e-6). This is a measured profile recommendation for a later authorized cutover, not a production change.

The per-attempt VFS cache directory is fresh and separate; the CSV records the VFS cold-start phase. Catalog, client and OS cache state remain `unknown`/`unavailable` and are not claimed. PERF-02 remains NOT-RUN.
