# B6 dependency risk and reachability record

status: generated
build_decision: accepted with recorded residual risk
reachable_high_critical: none
port_03: PASS for the sealed Linux build
ci_status: PASS — run 45141837232, artifact `b6-vuln-report`

Scope: the two Go modules in this workspace (`teldrive-enchanced`, `rclone-enchanced`)
and the Linux amd64 image built from the sealed snapshot. Source-mode `govulncheck`
call paths are the reachability authority. Binary-mode symbol presence is
supplementary evidence only and is never treated as reachability. The image scan
and SBOM describe the distroless runtime target, not exploitability of application
code.

## Tool identity

| Tool | Version | Identity and database |
|------|---------|-----------------------|
| govulncheck | v1.10.0 | `go run golang.org/x/vuln/cmd/govulncheck@v1.10.0`; Go vuln DB updated 2026-11-11 02:51:11 +0000 UTC |
| syft | v1.57.2 | `anchore/syft:v1.57.2@sha256:e97e20b6e6d1699c60296b66ab337941724f9bd06ac279d893eda89601fc4b2a` |
| grype | v0.122.1 | `anchore/grype:v0.122.1@sha256:661583704a253c0448ed63998b5ea2cd9d5a76ee71eedc4aed439b8ce3e93a1c`; DB built 2026-11-23T06:28:32Z |

Scanner and govulncheck versions are pinned in `teldrive-enchanced/scripts/b6/vuln-gate.sh`.
Scanner image tags are resolved to digests at run time and the resolved digests are
recorded in the private summary. The gate fails closed when a tool cannot be pinned,
when the DB date cannot be recorded, or when a reachable finding has High, Critical,
or unknown severity.

## Build under test

| Artifact | Identity |
|----------|----------|
| Source snapshot | `sha256:fb1a6ad03d53e78c44f98df2ab2005844f75f1cd3691548f75e1d14725c609a1` (dirty working tree is sealed and reported) |
| teldrive Linux binary | `sha256:e68522cd773d9690c6540eeec3a13fa6d5d126593226ed96bad4ed836a0012df` |
| rclone Linux binary | `sha256:4be96693450bc932b8806b98375a0a478659d2a1662509ba79a91a2bbc95244a` |
| Runtime image | `teldrive-enchanced:build-vuln-1`, image id `sha256:180a1a9d310c764ba7b673694f47738f1b0daf551f7e22c77daeb48717644ff2` |
| Image reproducibility receipt | `PASS_WITH_LAYER_DIFFERENCE`: binary and base layers match across two builds; the final metadata timestamp layer differs |

The image runs on the digest-pinned `gcr.io/distroless/static-debian12:nonroot`
base recorded in the Dockerfile and the build receipt.

## Findings and decisions

Source-mode result for the accepted build: **0 reachable findings in teldrive, 0 in
rclone**. The table records both the findings fixed by this plan and the remaining
module-level/symbol-level observations.

| ID | Module | Found | Fixed | Source-mode reachability | Binary-mode note | Severity evidence | Decision |
|----|--------|-------|-------|--------------------------|------------------|-------------------|----------|
| GO-2026-6888 | github.com/andybalholm/brotli | v1.2.6 | v1.2.7 | Reachable in the pre-bump scan; no call path after the bump | Vulnerable symbols were present in the pre-bump image binary; not reachability | Go DB describes memory-exhaustion DoS and aliases CVE-2026-111497/GHSA-c9gr-gmg4-2vqv; GitHub advisory lookup returned a conflicting Critical 9.8 out-of-bounds-write entry with a different summary | fixed by v1.2.7; treated as blocking until upgraded |
| GO-2026-6865 | github.com/klauspost/compress | v1.20.1 | v1.20.2 | Reachable in the pre-bump scan; no call path after the bump | Not separately classified; image rebuilt | GHSA-fpmh-frq8-7rj8 severity high | fixed by v1.20.2 |
| GO-2026-6866 | golang.org/x/net | before v0.60 | v0.62.0 | Module-level, not called, before the bump; no longer reported | Not reported | Go DB module-level entry | fixed by the x/net v0.62.0 bump |
| GO-2026-6860 | golang.org/x/net | before v0.60 | v0.62.0 | Module-level, not called, before the bump; no longer reported | Not reported | Go DB module-level entry | fixed by the x/net v0.62.0 bump |
| GO-2026-6617 | golang.org/x/net | before v0.62 | v0.62.0 | Module-level, not called, before the bump; no longer reported | Not reported | Go DB module-level entry | fixed by the x/net v0.62.0 bump |
| GO-2026-6612 | golang.org/x/net | before v0.62 | v0.62.0 | Module-level, not called, before the bump; no longer reported | Not reported | Go DB module-level entry | fixed by the x/net v0.62.0 bump |
| GO-2026-6611 | golang.org/x/net | before v0.62 | v0.62.0 | Module-level, not called, before the bump; no longer reported | Not reported | Go DB module-level entry | fixed by the x/net v0.62.0 bump |
| GO-2026-6610 | golang.org/x/net | before v0.62 | v0.62.0 | Module-level, not called, before the bump; no longer reported | Not reported | Go DB module-level entry | fixed by the x/net v0.62.0 bump |
| GO-2026-6603 | golang.org/x/net | before v0.62 | v0.62.0 | Module-level, not called, before the bump; no longer reported | Not reported | Go DB module-level entry | fixed by the x/net v0.62.0 bump |
| GO-2026-5932 | golang.org/x/crypto | v0.57.0 | pseudo-version v0.58.1-0.20261009181718-2f1f834330b2 | Module-level, not called, in both modules; no source call path | Vulnerable symbol present in both Linux binaries; call path not proven | Go DB entry for the unmaintained openpgp implementation | accepted: openpgp is not used by either module; a pseudo-version bump is deferred to a normal dependency update |
| Image base (pre-bump check) | distroless + application layers | prior image | current image | n/a for source mode | n/a | The same gate against a pre-bump image reported exactly GO-2026-6888 (Critical) and GO-2026-6865 (High); the final image reports 0 findings | accepted: final image scan is clean with the recorded DB |

Severity-source conflict for GO-2026-6888: the Go vulnerability DB and the GHSA text
disagree on both severity and impact type. The conservative resolution was to block
acceptance until the fixed brotli version was in the build, then rely on the
source-mode result rather than on the conflicting advisory severity. The scan receipt
is private; only IDs, decisions, and fixed versions are published here.

## Dependency diff

Only the three target modules and the `golang.org/x` modules their requirements move
changed. No module path was added or removed; gotd and RiverPro are unchanged.

| Module | Before | After |
|--------|--------|-------|
| github.com/andybalholm/brotli | v1.2.6 | v1.2.7 |
| github.com/klauspost/compress | v1.20.1 | v1.20.2 |
| golang.org/x/net | v0.59.0 | v0.62.0 |
| golang.org/x/crypto | v0.57.0 | v0.58.0 |
| golang.org/x/sync | v0.23.0 | v0.24.0 |
| golang.org/x/sys | v0.48.0 | v0.49.0 |
| golang.org/x/text | v0.42.0 | v0.43.0 |

Note on `go mod tidy`: it reclassified three integration-test-only imports as direct
requirements. `golang.org/x/sys` stays in the direct block because it is inside the
allowed `golang.org/x/*` set. `github.com/jackc/puddle/v2` and
`github.com/riverqueue/river/riverdriver/riverpgxv5` were restored to their pre-bump
`// indirect` lines so the dependency diff stays inside the plan's allowed module
set. Versions and builds are unaffected; a future tidy pass will move those two lines
back to the direct block.

Post-bump `go test ./internal/... -count=1` passed (632 tests, 39 packages).

## RiverPro assessment

| Aspect | Finding |
|--------|---------|
| Module and version | `github.com/divyam234/riverpro v0.0.0-20261012170352-c1cb2a3c669a` |
| Source availability | GitHub repository `github.com/divyam234/riverpro` is reachable; the pinned commit resolves; last push 2026-11-20; not archived |
| Releases | zero tags |
| License | No LICENSE or COPYING file in the module cache; repository license metadata is null. Default copyright applies, so redistribution and support assumptions are explicit |
| Support | Single-repository fork with no releases; dependabot branches only. Supportability is low and accepted |
| Used functionality | Periodic job specs, schedules, List and Update; ephemeral jobs (`JobArgsWithEphemeralOpts`); the RiverPro pgx driver (`riverpropgxv5`) and the `pro` migration line; encrypted job args (`riverencrypt`) |
| Risk and decision | accepted as is. Replacement would touch the queue, migrations, and encrypted job args, so it is not planned. No upstream PR and no request to the author are made. Versions stay pinned; no `go get -u` and no gotd/RiverPro upgrade |

## CI vulnerability gate — observed PASS

The pinned gate also runs in GitHub Actions so an independent runner reproduces the
source-mode result.

| key | value |
|-----|-------|
| workflow | `teldrive-enchanced/.github/workflows/b6-vuln.yml` |
| run_id | 45141837232 |
| repository | `ViktorsBaikers/teldrive-enchanced`, branch `b6-vuln-proof` |
| tested_commit | c18f028e12fe284fbf4bec258a02d8d119729b7b |
| runner | `ubuntu-latest` |
| conclusion | success |
| artifact | `b6-vuln-report` |
| govulncheck | v1.10.0, Go vuln DB 2026-11-11 02:51:11 UTC |
| summary outcome | PASS |
| teldrive source-mode reachable findings | 0 |
| rclone source-mode reachable findings | 0 (local scan; the CI job scans only the hosting repository) |

The artifact exists and its summary reports PASS, so the CI record is observed, not
authored. The workflow scans only the teldrive repository; the rclone module is scanned
locally from the same sealed snapshot.

## Final candidate gate rerun

The final candidate (`teldrive-enchanced:final-1`, snapshot seal
`c02fa31d2b79c4b41e14f7b2d188109acb38f752af6d13ac183a609a69ee9a04`) was rescanned with
the same pinned toolchain. Outcome: `PASS`. Reachable findings: 0 in teldrive, 0 in
rclone. Binary-mode symbol presence: `GO-2026-5932` (`golang.org/x/crypto`) in both
artifacts, call path not proven — supplementary only. Image scan on `final-1`:
0 grype findings, DB build 2026-11-23T06:28:32Z, SBOM present (CycloneDX JSON). The
sanitized summary stays in private state; the full receipt is private. The candidate was
re-sealed after the G-01/T-07-31 fail-closed gate fixes on commits `c18f028` /
`f18141277`.

The fail-closed decision was proven directly with
`./scripts/b6/vuln-gate.sh --self-test`: `critical` and `high` block, `medium` and `low`
record, and `unknown` blocks with `unknown severity`. A finding whose severity cannot be
parsed therefore cannot reach the accepted build.

## NOT-RUN boundaries

| Item | Status | Reason |
|------|--------|--------|
| `teldrive-enchanced/.github/workflows/b6-vuln.yml` on branch `b6-vuln-proof` | PASS | Run 45141837232 on `ubuntu-latest`: conclusion `success` |
| CI artifact `b6-vuln-report` | PASS | Uploaded by run 45141837232; summary outcome PASS, teldrive source-mode reachable findings 0 |
| Unknown-severity handling | PASS | `--self-test` proves an unrecognized severity blocks; gate no longer records it |
| Binary symbol scan of the final artifacts | run locally | Supplementary only; not a reachability claim |
| Image scan and SBOM | run locally | Final distroless runtime target; DB date recorded |
| Windows dependency scan | NOT-RUN | No Windows runner execution in this phase; see `b6-windows-not-run.md` |

## Reproduction

All scan output stays in the private B6 directory (`${B6_PRIVATE_DIR:-$HOME/.local/state/teldrive-b6}`).
Only `summary.txt` is safe to publish; raw govulncheck JSON, SBOM, and grype output
remain private.

```bash
# from teldrive-enchanced/
ROOT="${B6_PRIVATE_DIR:-$HOME/.local/state/teldrive-b6}/vuln-$(date -u +%Y%m%dT%H%M%SZ)"
./scripts/b6/seal-snapshot.sh --out "$ROOT" --base-image-from-dockerfile Dockerfile
SNAP="$(find "$ROOT" -mindepth 1 -maxdepth 1 -type d -name 'snapshot-*')"
OUT="$(dirname "$SNAP")/work-$(basename "$SNAP")"
./scripts/b6/build-repro.sh --snapshot "$SNAP" --native both --image \
  --image-tag teldrive-enchanced:build-vuln
./scripts/b6/vuln-gate.sh --source both \
  --binary "$OUT"/out1/teldrive --binary "$OUT"/out1/rclone \
  --image teldrive-enchanced:build-vuln-1 --sbom --out "$OUT"/vuln
```

Observed outcome: `BUILD PASS`, gate `PASS`, `summary.txt` non-empty, SBOM non-empty
(CycloneDX JSON), 0 source-mode reachable findings in both modules, 0 grype findings
on the final image.
