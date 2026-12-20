# B5 measured optimization report

status: generated
attestation_sha256: 4d119ff872bcdcf206f8701b948c2904bdd946b6b8145d05521536e1c6f6fe3f
PERF-02: NOT-RUN
playback_gap: API aggregates and synthetic probes are never original-quality playback evidence
write_back: production runs 2h; the 24h value is the product intent and is not active
production_change: none
decision: not-run operator-not-run-b5-candidates

## Series

| series | candidate | variable | baseline | candidate | n | median_ns | p95_ns | iqr_ns | verdict | target_status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| b5-reference-r3 | reference | reference | 0 | 0 | 61 | 530934730 | 7712132511 | 6454237082 | reference | not-approved |
| b5-vfs-read-chunk-streams-r3 | vfs-read-chunk-streams | vfs_read_chunk_streams | 4 | 1 | 40 | 497602744 | 767906616 | 127661857 | accept | met |
| b5-vfs-read-ahead-r1 | vfs-read-ahead | vfs_read_ahead | 128M | 16M | 0 | 0 | 0 | 0 | not-run | not-run |
| b5-upload-r1 | upload-concurrency | upload_concurrency | 1 | 4 | 0 | 0 | 0 | 0 | not-run | not-run |

## Targets

| series | metric | operator | approved | measured | n | status |
| --- | --- | --- | --- | --- | --- | --- |
| b5-vfs-read-chunk-streams-r3 | origin_request_count_per_logical_byte | <= | 0.00000289 | 0.000000858307 | 20 | met |

## Guardrails

| series | load_sessions | retry | duplicate_range | republication | mount_present | series_reserved |
| --- | --- | --- | --- | --- | --- | --- |
| b5-reference-r3 | 0 | 0 | 0 | 0 | 0 | 0 |
| b5-vfs-read-chunk-streams-r3 | 0 | 0 | 0 | 0 | 0 | 0 |

## Decisions and limits

| series | verdict | target_status | decision_ref |
| --- | --- | --- | --- |
| b5-reference-r3 | reference | not-approved | operator-approved-b5-reference-r3 |
| b5-vfs-read-chunk-streams-r3 | accept | met | operator-corrected-target-b5-vfs-read-chunk-streams-r3 |
| b5-vfs-read-ahead-r1 | not-run | not-run | operator-not-run-b5-candidates |
| b5-upload-r1 | not-run | not-run | operator-not-run-b5-candidates |

A rejected candidate is reverted to its baseline value; an accepted client option is a recommendation for a later authorized cutover, not a deployment.

## Evidence

| series | manifest_sha256 | csv_sha256 |
| --- | --- | --- |
| b5-reference-r3 | 302d26c78e50ff392d238f1f8e763f602caaac51883fb39c72473d05caa5fae0 | 88931ccf571f4730356bb1f6aaa1937d5e4935c16e089d06c51018acf83db6ef |
| b5-vfs-read-chunk-streams-r3 | c4f64cf814843984cb8dbf5106b551cfef660ae8b4bedcf3306b02842d0f10ba | b2af057ad6786413973083dd8dc89a269bdca8d201747b8f7174993769fae78e |
| b5-vfs-read-ahead-r1 | not-applicable | 8165c00b1aef611037a46307e3bd63153f5ec16d99591a558f5793cfa5608b0c |
| b5-upload-r1 | not-applicable | 8165c00b1aef611037a46307e3bd63153f5ec16d99591a558f5793cfa5608b0c |

Private manifests, ledgers, receipts, and public CSVs are retained and not deleted.

