# B5 reference series summary

series_id: b5-reference-r3
kind: reference
revision: b5-r3
series_manifest_sha256: 302d26c78e50ff392d238f1f8e763f602caaac51883fb39c72473d05caa5fae0
approval_sha256: 0902aac5e209f73f7215b5cda082c95fe2cd2863a4b387395d7e4249a7600196
csv_sha256: 88931ccf571f4730356bb1f6aaa1937d5e4935c16e089d06c51018acf83db6ef
media_profile: normal-a
cache_state: cold-start
load_profile: idle
n_attempts=61 n_observed=61 n_completed=61 n_failed=0 n_limited=0 n_cancelled=0 n_censored=0 n_unavailable=0
median_ns=530934730 p95_ns=7712132511 iqr_ns=6454237082 p95_status=stable-tail

## Layered statistics

| layer | n_observed | n_completed | n_censored | median_ns | p95_ns | iqr_ns | p95_status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| transfer | 20 | 20 | 0 | 7325053070 | 8236776306 | 771483839 | stable-tail |
| http | 21 | 21 | 0 | 312602971 | 639479076 | 98152782 | stable-tail |
| vfs | 20 | 20 | 0 | 514319624 | 624300574 | 97306042 | stable-tail |

## Attempts

r3-xfer-01,r3-capture-01,r3-http-01,r3-http-02,r3-http-03,r3-http-04,r3-http-05,r3-http-06,r3-http-07,r3-http-08,r3-http-09,r3-http-10,r3-http-11,r3-http-12,r3-http-13,r3-http-14,r3-http-15,r3-http-16,r3-http-17,r3-http-18,r3-http-19,r3-http-20,r3-vfs-01,r3-vfs-02,r3-vfs-03,r3-vfs-04,r3-vfs-05,r3-vfs-06,r3-vfs-07,r3-vfs-08,r3-vfs-09,r3-vfs-10,r3-vfs-11,r3-vfs-12,r3-vfs-13,r3-vfs-14,r3-vfs-15,r3-vfs-16,r3-vfs-17,r3-vfs-18,r3-vfs-19,r3-vfs-20,r3-xfer-02,r3-xfer-03,r3-xfer-04,r3-xfer-05,r3-xfer-06,r3-xfer-07,r3-xfer-08,r3-xfer-09,r3-xfer-10,r3-xfer-11,r3-xfer-12,r3-xfer-13,r3-xfer-14,r3-xfer-15,r3-xfer-16,r3-xfer-17,r3-xfer-18,r3-xfer-19,r3-xfer-20

## Target proposal

No target proposed. No target approved. A numerical target requires a separate decision after reference evidence is reviewed.

PERF-02: NOT-RUN. Plex playback was not measured; playback remains NOT-RUN.

## Verdict

No acceptance verdict applies to a reference series. This summary reports measurements only; it selects no candidate and approves no target.

