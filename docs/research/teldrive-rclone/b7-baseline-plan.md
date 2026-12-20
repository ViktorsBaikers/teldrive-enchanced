# B7 baseline reference plan

Status: draft. The sealed candidate identity and the operator approval belong to plan 08-13. No private manifest, approval file, or key exists yet.

## Purpose

Repeat the available baseline matrix after restore and final acceptance, using the same finite envelope as B0/B5. This is measurement evidence, not a release gate by itself.

## Cells

| Cell | Scope | Fixture | Status |
| --- | --- | --- | --- |
| HTTP range | Direct HTTP range reads against the isolated test service | 32 MiB verified fixture per read cell | planned |
| Separate VFS | rclone VFS read path against the isolated test service | 32 MiB verified fixture per read cell | planned |
| Upload/download | Upload, then independent download and full SHA-256 | 32 MiB verified fixture | planned |
| Plex API aggregates | Read-only Plex API aggregates (no playback claim) | none | planned |
| Plex original-quality playback | Real playback sessions | none | NOT-RUN |

The playback cell stays NOT-RUN. Plex API aggregates are recorded as observation only and never promoted to playback proof.

## Envelope

- Per-trial deadline: 180 seconds. A trial that reaches the deadline stops and records the terminal receipt.
- Series cap: 8 GiB total test traffic. Reaching either limit ends the series.
- Read fixture: 32 MiB, independently verified before use.
- Attempt limit: `series_trial_limit` in the manifest; the reference series uses 41 and must never exceed it.
- Cache state: `cache-replay-no-new-origin`. Other accepted states (`cold-start`, `cache-replay-origin-active`, `mixed`) are not used by this series.

## Per-attempt configuration

Every attempt binds its own private config file, mode 0600, outside the checkout. The manifest stores the SHA-256 of that file in `attempts[<attempt_id>].config_sha256`. A changed config invalidates the manifest.

## Manifest approval

1. Build the draft manifest with `kind: reference`, `load_profile: idle`, `media_profile: normal-a`, `cache_state: cache-replay-no-new-origin`, positive `cache_reserve_bytes` and `per_trial_byte_limit`, and `arm: baseline` for every attempt.
2. Leave `approval_sha256`, `approved_at`, and `decision_ref` empty.
3. Print the approval content hash: `series-manifest-hash --series <path> --content-hash`.
4. Check the draft: `series-manifest-check --series <path> --draft` must print `manifest-check: PASS`.
5. The operator approves that content hash in plan 08-13. The approval digest is then mirrored into the manifest as `approval_sha256`.
6. Recompute `series_manifest_sha256` after the approval digest is stored, then check the final manifest: `series-manifest-check --series <path> --final`.

The content hash excludes `approved_at` and `decision_ref`, so mirroring the approval metadata does not change the digest the operator approved. The stored manifest hash covers the whole file, including `approval_sha256`.

## Outcome rules

- PASS: every measured cell meets its declared criteria and every attempt has a terminal receipt.
- FAIL: a measured cell fails, a guardrail is breached, or integrity does not match.
- NOT-RUN: the cell was not executed. NOT-RUN is recorded explicitly and never counted as PASS.

The playback cell is NOT-RUN for B7.
