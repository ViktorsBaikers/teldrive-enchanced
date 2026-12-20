# B0 targets

status: approved
approval: operator-approved-headless-b0
approved_at: 2026-11-22
baseline_sha256: 8c8afb03cf1363dc093c59fa37fab9e79e15632e7e82dc97d74ff821b657bea8
headless_evidence_sha256: 7acfd459d0521fc1ed3363ef5be68f94e6efeeff6782e8f4759eb7f1e4ac73ae
baseline: b0-baseline.md

The operator explicitly approved the headless-decoder deviation and the exact target values below on 2026-11-22. Approval is bound to the baseline and headless evidence hashes above.

## Measured baseline

| Layer / metric | Measured |
| --- | --- |
| HTTP first byte | median 187.7 ms, p95 520.1 ms, n=63 |
| VFS first byte | median 11.0 ms, p95 209.9 ms, n=175 |
| tracer upload | 33,554,432 bytes / 0.718 s ≈ 46.7 MB/s |
| tracer download | 33,554,432 bytes / 6.732 s ≈ 5.0 MB/s |
| headless four-stream first frame | 0.56–0.65 s |
| headless four-stream stalls | no progress gap above 0.50 s in the 30 s cell |
| headless seek to 300 s | 0.81–1.57 s to first frame |
| headless mixed transfer | 4/4 streams PASS, 32 MiB upload/download SHA-256 match, owned namespace purged |

## Approved targets

| Condition | Metric | Operator | Value | Min attempts |
| --- | --- | --- | --- | --- |
| normal-a HTTP | http_ttfb_p95_ms | <= | 470 | 20 |
| normal-a VFS | vfs_first_byte_p95_ms | <= | 190 | 20 |
| headless four-stream | first_frame_ms | <= | 800 | 4 actors |
| headless four-stream | stall_gap_ms | <= | 750 | 4 actors |
| headless seek | first_frame_ms | <= | 2000 | 4 actors |
| upload | upload_bytes_per_second | >= | 40000000 | 20 |
| download | download_bytes_per_second | >= | 5000000 | 20 |

These values are approved requirements under the operator-authorized headless-decoder deviation. Playback remains a headless tier; Plex API registered one session, not four. The approval does not extend to production cutover or to a real Plex-client claim.
