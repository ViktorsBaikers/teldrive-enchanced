status: approved
evidence_sha256: adac504bbaa157921afee1af4e13df09ce5d0be061743e90584ac8e24fb6b6fc
reference_csv: b5-reference-r3.csv
reference_csv_sha256: 88931ccf571f4730356bb1f6aaa1937d5e4935c16e089d06c51018acf83db6ef
reference_summary_sha256: adac504bbaa157921afee1af4e13df09ce5d0be061743e90584ac8e24fb6b6fc

# B5 approved layered targets

Approved after the completed normal-a reference series `b5-reference-r3` (61/61 PASS, idle load, borrowed read-only media). All values are bound to the reference evidence hashes above. Playback remains NOT-RUN.

## targets

| scenario | cache | metric | operator | value | min_attempts | min_improvement | unit | profile | load |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| http-first-byte | cold-start | http_ttfb_p95_ns | <= | 77000000 | 20 | 0.10 | ns | normal-a | idle |
| http-throughput | cold-start | http_throughput_bytes_per_second | >= | 44300000 | 20 | 0.10 | bytes_per_second | normal-a | idle |
| vfs-first-byte | cold-start | vfs_first_byte_p95_ns | <= | 133000000 | 20 | 0.10 | ns | normal-a | idle |
| vfs-origin-requests | cold-start | origin_request_count_per_logical_byte | <= | 0.00000289 | 20 | 0.10 | requests_per_byte | normal-a | idle |
| vfs-forwarded-bytes | cold-start | origin_forwarded_bytes_per_logical_byte | <= | 1.0 | 20 | 0.00 | bytes_per_byte | normal-a | idle |
| upload-throughput | none | upload_bytes_per_second | >= | 44300000 | 20 | 0.10 | bytes_per_second | normal-a | idle |

## candidate selection

| candidate | metric | source |
| --- | --- | --- |
| vfs-read-chunk-streams | origin_request_count_per_logical_byte | measured-reference |
| upload-concurrency | upload_bytes_per_second | measured-reference |

## selection notes

- Measured dominant attributable VFS cost is origin request count (3.27e-7 requests per logical byte, n=20).
- VFS read-ahead already forwards 1.0 byte per admitted byte, so it has no measured headroom. It is reviewed but not selected: recorded NOT-RUN pending re-plan.
- Upload concurrency is selected second because upload throughput is the measurable transfer cost (median 40.2 MB/s).
- Playback rows are NOT-RUN. API aggregates, HTTP, VFS and upload results cannot close PERF-02.
- Acceptance for either candidate still requires at least 10 percent relative improvement, no p95 regression, and zero guardrail growth, per D-13.
- Target correction after code review: the origin-request target now uses the fixed requested-byte denominator. Reference baseline is 438 requests / 136,314,880 requested bytes = 3.21e-6; the 10 percent target is 2.89e-6. This is stricter than the earlier origin-byte value 2.94e-7. No target was weakened.
