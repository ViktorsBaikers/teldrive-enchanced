# B5 playback gap — PERF-02 NOT-RUN

status: NOT-RUN
requirement: PERF-02
reason: playback-sessions-not-run
decision: D-04

## What is proven

- HTTP, VFS and standalone upload/download measurements completed under the approved reference and candidate series.
- The streams candidate was accepted on origin request count per logical byte with idle load and zero guardrail growth.
- No HTTP, VFS, upload, API aggregate, or synthetic probe result is presented as playback proof.

## What is missing

Closing PERF-02 requires a separate external artifact with:

- four distinct owned original-quality playback sessions;
- per-session start, seek, stall and transcode observations;
- a documented upload and download overlap window;
- evidence that those sessions are real client playback, not API aggregates;
- a separate external decision that accepts the artifact.

Plex API aggregates with session counts and unknown modes cannot close PERF-02. Zero-session snapshots and repeated synthetic probes also cannot close it. Those shapes are rejected by `evaluatePlayback` and always emit `PERF-02: NOT-RUN`.

## Disposition

PERF-02 remains NOT-RUN. This document records the gap; it does not claim a playback pass or a production change.
