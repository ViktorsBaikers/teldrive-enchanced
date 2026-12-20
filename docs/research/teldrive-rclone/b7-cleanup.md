# B7 cleanup evidence

Schema: b7-cleanup-v1

| key | value |
| --- | --- |
| plan | 08-11 |
| status | PASS — no owned isolated resource remained; release inputs intact; cache and media unchanged |
| manifest | private, 9 release inputs, 0 containers, 0 networks, 0 mountpoints, 0 work directories, 0 audit directories |
| receipt | `cleanup: PASS containers=0 networks=0 paths=0 release_inputs_present=true cache_unchanged=true media_unchanged=true` |
| production dump | deleted in plan 08-01 after a verified restore; not re-deleted here |

## What cleanup did

- Collected a manifest from only `b7-` containers and networks, private `b7-*` work directories, private mountpoints, and `__teldrive_audit_` directories under the private root.
- No owned isolated resource remained: every earlier plan removed its own container, network, mountpoint, and work root.
- The manifest recorded nine exact release inputs (candidate snapshot manifest and digest, build receipt, both sealed binaries, vulnerability summary, SBOM, schema-compat receipt, prior cleanup receipt) and refused to treat them as deletion targets.
- `--execute` removed nothing and asserted afterwards that no `b7-` container or network exists, no manifest path remains, and every release input still exists.

## Preservation evidence

| invariant | result |
| --- | --- |
| release inputs present after cleanup | true |
| dirty VFS cache inventory unchanged (read-only listing hash) | true |
| media root inventory unchanged (top-level listing hash) | true |
| media library written or deleted | no |
| dirty cache deleted or flushed | no |
| broad `__teldrive_audit_*` purge | no |

## Dirty cache and open uploads (carried to rollback)

From `b7-schema-compat.md`, read-only against the restored metadata:

- open upload sessions: 9
- completing sessions: 0
- stored upload parts: 11,859
- live VFS queue: NOT-RUN (no RC endpoint supplied)

The dirty VFS cache was inventoried read-only and never deleted. Its contents stay in place for the rollback procedure.

## Operator-owned deletions

none existed — every phase-8 write used the filesystem Telegram backend under a private root, so no production-adjacent or test Telegram object was created and none required operator deletion.

## Boundary

Only the phase's own isolated resources were eligible for deletion. No media path, production mount, dirty cache, or unlisted resource was touched. The production dump was already deleted by plan 08-01 after a verified restore.
