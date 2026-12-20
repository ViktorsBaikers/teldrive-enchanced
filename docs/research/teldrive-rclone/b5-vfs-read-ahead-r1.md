# b5-vfs-read-ahead-r1 disposition

series_id: b5-vfs-read-ahead-r1
revision: b5-c1
status: NOT-RUN
decision_ref: operator-not-run-b5-candidates
reason: candidate-not-selected
evidence: b5-reference-r3.csv, b5-reference-summary.md, b5-targets.md

## Reason

The approved candidate selection ranks `vfs-read-chunk-streams` first because the measured dominant attributable VFS cost is origin request count (3.27e-7 requests per logical byte, n=20). VFS read-ahead already forwards 1.0 byte per admitted byte, so the reference shows no measured headroom for that variable.

Per Plan 06-03 Task 2, a candidate not ranked first by the approved selection is recorded NOT-RUN pending a re-plan. No read-ahead series was approved or started. The CSV contains the exact new series header and no data rows.

## Boundaries

- No origin read, mount, cache, media change, or production action.
- No target weakened and no acceptance claimed.
- PERF-02 remains NOT-RUN.
