# B6 build provenance and image reproducibility

Schema: b6-provenance-v2

This record has three parts. The first is the final candidate, re-sealed after the
fail-closed gate fixes, bound to the current grouped commits. The second records the
earlier sealed candidates that later re-seals superseded. The third keeps the earlier
pre-grouping build for history. The private `final-receipt.json` is the authority for
the final values; it is referenced by name only, never by host path.

## Final candidate — re-sealed after the fail-closed gate fixes

Sealed by plan 07-08 rework from clean trees. Both repositories report no tracked diff
and no untracked files at seal time. The previous candidate receipt and snapshot are not
reused; every value below comes from the new seal.

| key | value |
| --- | --- |
| teldrive_checkout_revision | c18f028e12fe284fbf4bec258a02d8d119729b7b |
| teldrive_checkout_dirty | false |
| rclone_checkout_revision | f181412774f26813d2d8491e9b271e30151211de |
| rclone_checkout_dirty | false |
| fork_version | v0.1.0-enchanced |
| rclone_upstream_base | v1.76.0 |
| go_toolchain | go1.27.4 |
| bun_version | 1.4.2 |
| ogen_generator | v1.24.0 |
| sqlc_generator | v1.30.0 |
| snapshot_manifest_digest | 05cc3edf0b0a9a5ba59bf096f0012562fbee35d4c4cfffa5f9b26d9f7d3a229e |
| snapshot_seal_file_sha256 | c02fa31d2b79c4b41e14f7b2d188109acb38f752af6d13ac183a609a69ee9a04 |
| golang_base_digest | sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 |
| bun_base_digest | sha256:d888c0ae6c86d7866ff10c5aafdd9077b36aee6455b33dd270fb93c0dd5cef6f |
| distroless_base_digest | sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab |
| server_image_tag | teldrive-enchanced:final-1 |
| server_image_digest | sha256:379ccdf1091019db567ddc7a94dfb1c8da3ded41cf58633ab3820e3febbbbfd0 |

`snapshot_manifest_digest` is the value inside the sealed `snapshot.sha256` and is the
digest embedded in every artifact. `snapshot_seal_file_sha256` is the SHA-256 of that
file, which is what the final receipt records as `snapshot_sha256`.

The TelDrive HEAD adds `c18f028` `fix(07-08): block reachable findings with unknown
severity` on top of candidate #2. It changes only `scripts/b6/vuln-gate.sh`: the severity
decision now treats an unrecognized severity as blocking instead of recordable. The
rclone HEAD adds `f18141277` `fix(07-08): fail closed on missing or failed Windows
execution`: `scripts/b6/upstream-gate.sh --full` now exits non-zero unless a sanitized
Windows execution proof passes, or the operator supplies an explicit
`--accept-windows-not-run --reason TEXT` that records `NOT-RUN (accepted)`. These are
the G-01 and T-07-31 fail-closed fixes. No source changed after this seal.

## Final artifacts

| artifact | sha256 |
| --- | --- |
| teldrive_native_binary | 2cc4a8082759ecb5e8d58108be20139bb4f6f0489ae6f6edb8d7c7a2af7543ac |
| rclone_native_binary | 59797af8b80ff58800217e2a81d01c205213a5e50e640551725635f53ff9d2ba |
| ui_dist_manifest | 5b79b9d12ee629720f91b77cc6d88bafd7bdb60f9348167f0588bced3fe65c76 |
| image_embedded_binary | 2cc4a8082759ecb5e8d58108be20139bb4f6f0489ae6f6edb8d7c7a2af7543ac |
| image_id_final_1 | sha256:379ccdf1091019db567ddc7a94dfb1c8da3ded41cf58633ab3820e3febbbbfd0 |
| image_id_final_2 | sha256:e059afd33ca18746f5b791a59b51e924821b06c8cdde2cd2c153a7c77ef0874a |
| image_app_layer_final_1 | sha256:d26f8020e5da2f7bb5ebf4666b50d2092a25aabb66f5be49ff812a6ef7c5bad2 |
| image_app_layer_final_2 | sha256:329216300449139f1be91829eee902f59695c8b8a290eb0c0d26b83b895c7d14 |

Both native builds in both runs produced identical bytes. Both UI builds produced the
identical sorted dist manifest. Both image builds embedded the identical binary digest
and share identical base layers, because all three base references are digest pinned.
The final application layer differs and the two image IDs differ; the image outcome is
`PASS_WITH_LAYER_DIFFERENCE`, not full image-ID equality.

## Commands

Run from the repository root with a private output root (recorded here as
`<private-root>`):

```bash
teldrive-enchanced/scripts/b6/seal-snapshot.sh \
  --out <private-root>/final-<UTC timestamp> \
  --base-image-from-dockerfile teldrive-enchanced/Dockerfile
SNAP="$(find <private-root>/final-<UTC timestamp> -mindepth 1 -maxdepth 1 -type d -name 'snapshot-*')"
teldrive-enchanced/scripts/b6/build-repro.sh --snapshot "$SNAP" \
  --native both --ui --image --image-tag teldrive-enchanced:final
teldrive-enchanced/scripts/b6/verify-metadata.sh \
  --teldrive-binary <private-root>/final-<UTC timestamp>/work-<snapshot>/out1/teldrive \
  --rclone-binary <private-root>/final-<UTC timestamp>/work-<snapshot>/out1/rclone \
  --image teldrive-enchanced:final-1 \
  --receipt <private-root>/final-<UTC timestamp>/work-<snapshot>/receipt.json
```

The image build used `docker buildx build --no-cache --load --provenance=false` with
`VERSION`, `COMMIT`, `BUILD_DATE`, `SNAPSHOT`, `DIRTY`, `SOURCE_DATE_EPOCH`, and
`DISTROLESS_DIGEST`. No image was pushed or started.

## Status

- status: PASS — source seal verified by fresh extraction; exactly one `snapshot-*` directory.
- status: PASS — TelDrive and rclone native builds reproduced identical SHA-256 in two runs.
- status: PASS — both UI builds produced the identical sorted dist manifest.
- status: PASS — both image builds embedded the identical binary digest.
- status: PASS — base image layers are identical across the two image builds.
- status: PASS_WITH_LAYER_DIFFERENCE — final application layer differs; exact digests are recorded above and it is not a binary or UI failure.
- status: PASS — image labels `revision`, `version`, `base.name`, `base.digest`, `source.snapshot`, and `source.dirty` are non-empty and match the final receipt and binaries.

## Supersession of earlier evidence

The earlier Docker service check and the earlier mount observations are
pre-grouping evidence, superseded by the final single-snapshot rerun. They were produced before plan
07-07 grouped the commits, so their sealed snapshot digest and their binaries do not
carry the final grouped commit metadata. They remain valid functional observations of
the code paths they exercised, and nothing here claims they were built from the final
commit. Because their artifact digests (for example the earlier TelDrive binary
`efe4586f78a642ed296ac4f92867b94a4058497ab3e901515dbb8194246825ea`) differ from the
final artifacts above, no receipt proves artifact identity, and the earlier runs are not
described as identical to the final candidate.

The final candidate carries the grouped commit metadata: the binaries report
`commit c18f028` / `f18141277`, the snapshot digest, and `dirty: false`; the image labels
repeat the revision and the source snapshot digest.

### Earlier sealed candidate #2 (superseded by the fail-closed gate fixes)

The second sealed candidate was produced after the CR-01/WR-01/WR-02 fixes but before
the G-01/T-07-31 fail-closed gate fixes. Its receipt, snapshot, and image were replaced
by this re-seal and are not current evidence.

| key | value |
| --- | --- |
| teldrive_checkout_revision | 49ca8ee831fedca4cb9505e603995c329f6b82b4 |
| rclone_checkout_revision | a03b7e5af9fff4e18ae853144af8ee8b1b2c074e |
| snapshot_seal_file_sha256 | 82c97498e9339f4f22e4ebab763d4067f6fa01ea5fdd3f7fe9e3d4910e73b4e2 |
| teldrive_native_binary | 54fbd4b749ac73e85e44d28735edfcd81933c3673ba4e9e5208b3adef2a2c213 |
| rclone_native_binary | 43474c6780662f14dc0c88aafd03bbf0bcdc3ea021d906e79ca2c8c4e1994ffb |
| server_image_digest | sha256:bd49f860a2f3fe06769aa7e7473b7c77c333dda3ee4dba37f0504e59fc9e2443 |
| vulnerability_ci_run | 45133068041 (`success`) |
| windows_ci_run | 45133064755 (`failure`, eight tests) |

That candidate is superseded because its vulnerability gate could still record an
unknown severity and its upstream gate could not separate an accepted Windows NOT-RUN
from missing evidence. Its Docker, mount, and vulnerability observations were
re-executed on candidate #3; its CI runs remain historical.

### Earlier sealed candidate #1 (superseded by the review rework)

The first sealed candidate was produced before the CR-01/WR-01/WR-02 fixes. Its receipt,
snapshot, and image were replaced by the candidate #2 re-seal and are not current
evidence.

| key | value |
| --- | --- |
| teldrive_checkout_revision | 1560168a45534d74d2ddf4abbf39c3a94fc5bd2e |
| rclone_checkout_revision | 2a9ebba858544e6ccdf182d769164fd6f17f41bd |
| snapshot_seal_file_sha256 | 63d8f8b3f8a455fe3c023b33516634d890335df343205608c72e9c5dec2d295d |
| teldrive_native_binary | 93fb222554feb1b86775c09463f4fb37f3983e6cafb8ff95ae43ccdbebcf81a9 |
| rclone_native_binary | c5dae48c47907e2d871ed6cc0018e3eba2b28abfe683a349f0630483b393ac3b |
| server_image_digest | sha256:c0cf742f92caf61ca56c35115da78e023e07cfa37696be4cf5f50b7238666c91 |

That candidate is superseded because the review found a vfs-cache held-guard deadlock
(CR-01) and two evidence-gate defects (WR-01, WR-02). Its Docker and mount observations
remain valid functional evidence for the code paths they exercised, but they do not
bind the current commits.

### Historical pre-grouping build (superseded, not final)

| key | value |
| --- | --- |
| teldrive_checkout_revision | 5e65f132fa1b94b7e31c2606e2746516fc6f5130 |
| teldrive_checkout_dirty | true |
| rclone_checkout_revision | 56cc4b567fc6b405c7960d1356ecdfd0e25c758e |
| rclone_checkout_dirty | true |
| snapshot_manifest_digest | 8a30edd16fc1268fd11df7ea64d664df1d300a9cecd64431f566ebf85e2b8fb7 |
| teldrive_native_binary | efe4586f78a642ed296ac4f92867b94a4058497ab3e901515dbb8194246825ea |
| rclone_native_binary | b91e773dd211510925e31ac3b740b5f6f7389609776a0acb12bd9adf134a319f |
| ui_dist_manifest | 5b79b9d12ee629720f91b77cc6d88bafd7bdb60f9348167f0588bced3fe65c76 |
| image_id_run1 | sha256:73dc037bb8958c6e1eefca351626474a770abe97de5219d2f72696277268d415 |
| image_id_run2 | sha256:24f8357c166c470bb90d47a03cd381b68db52eb0612a4ed7f7eb6161f74242f0 |

The UI dist manifest is stable between that build and the final candidate; the native
binaries are not, because they embed different commit and snapshot metadata.

## Limitation

The final `COPY` layer and the image index/config are not byte-reproducible here. The
application layer digest differs even though the embedded binary is identical and the
copied file mtime was normalized from `SOURCE_DATE_EPOCH`. This gate therefore covers
the binary, the UI manifest, the base layers, and the declared labels; it does not
claim full image-ID equality. Reproducibility is claimed only for Linux amd64; Windows
execution and image reproducibility are not part of this result.

Recorded values are hashes and versions only. The private receipt is referenced by
name, not by host path.
