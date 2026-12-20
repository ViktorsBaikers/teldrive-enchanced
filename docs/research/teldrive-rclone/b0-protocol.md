# B0: протокол измерений

**Revision:** `b0-r11`  
**Profiles:** `profiles-r3`  
**Статус:** EXPLICITLY APPROVED AND EXECUTED / 8 OF 8 PASS. Exact approved snapshot remains private.

## Scope и неизменяемые границы

После завершённого offline debug и явного revise_to_sample_warm_prefetch_explicit эта редакция запрашивает2 fresh reference captures и6 original-media cold-start/sampled-replay pairs. Успешные HTTP performance/transfer controls не повторяются. Это не Plex playback.

Не останавливать, перезапускать или перенастраивать TelDrive, PostgreSQL, существующий Plex, production mount или updater. Не менять schema, медиатеку, dirty cache, global page cache или приоритеты задач. Production write-back остаётся24h. Не устанавливать Plex, GUI, desktop, browser или playback client.

Оригиналы — borrowed read-only targets, никогда move/rename/overwrite/cleanup operands. Новых remote объектов эта серия не создаёт. Закрываются только собственные процессы, descriptors, gate и isolated read-only mounts. Новые private artifacts имеют owned audit directories; caches и receipts сохраняются. Remote cleanup запрещён.

Используется существующий Plex API только для фоновых агрегатов. Playback, frames, TTFF, stalls, original quality и six-actor overlap остаются manual NOT-RUN по решению пользователя. HTTP/VFS не заменяет это доказательство.

## Идентичности и sampling

Существующие private mappings normal-a/heavy закреплены без изменения оригиналов. Серия использует оба профиля ниже; normal-b/normal-c остаются для отложенных ручных просмотров.

| Alias | Container / codecs | Frame | Size, bytes | Duration, ms | Mean, bit/s |
|---|---|---|---:|---:|---:|
| normal-a | mp4 / H.264 / AAC | 3840×2160 | 8696791848 | 8698965 | 7998001 |
| heavy | mpegts / HEVC / TrueHD | 3840×2160 | 156578697216 | 6483360 | 193206852 |

Оба API generation=1. Точные file IDs, names, roots, ETags и Plex token остаются только в private0600 configs. Peak bitrate неизвестен. Выбор normal-b/normal-c для будущих четырёх просмотров не изменён.

Для размера S семь ranges: `[0,1048576)`, `[S/2,S/2+1048576)`, `[S-1048576,S)`, `[65536,131072)`, `[S/2+65536,S/2+131072)`, `[131072,196608)`, `[S-131072,S-65536)`. Integer division используется для S/2. Один sequence —3407872 bytes (3.25MiB).

Первая reference-попытка каждого профиля получает ровно эти HTTP ranges и сохраняет SHA-256 каждого полного тела. Последующие HTTP/VFS сравнивают bytes с этими fingerprints. Это sampled cross-layer consistency относительно API snapshot, не independent full-film SHA-256 и не проверка всех bytes фильма.

Перед/после каждого trial metadata должны совпадать по ID/name/kind/status/size/generation/ETag. Каждый content response обязан иметь закреплённый content ETag; HTTP также требует206, точные Content-Range/length и полное тело. Сервер не обеспечивает If-Match: контроль выполняет harness; неизменность bytes вне samples не утверждается.

## Конечная серия b0-r11

Восемь новых одноразовых IDs, в указанном порядке. Первый FAIL/LIMITED/CANCELLED/NOT-RUN останавливает серию. Нет автоматического повтора или продолжения по spent authority.

| Attempt IDs | Count | Operation | Верхний file-body bound |
|---|---:|---|---:|
| media-r11-reference-normal-a-01, media-r11-reference-heavy-01 | 2 | Fresh seven-range fingerprints bound to this protocol | 6815744 |
| media-r11-vfs-normal-a-01, media-r11-vfs-normal-a-02, media-r11-vfs-normal-a-03 | 3 | Separate cold-start/sample-attestation/replay pairs | 3221225472 |
| media-r11-vfs-heavy-01, media-r11-vfs-heavy-02, media-r11-vfs-heavy-03 | 3 | Separate cold-start/sample-attestation/replay pairs | 3221225472 |

Новый максимум **6449266688 bytes (6GiB+6.5MiB)**, включая VFS prefetch/repeated bodies. Уже наблюдались736790904 production-facing file-body bytes; совокупный максимум **7186057592 bytes**, меньше8GiB. Logical mounted reads и summaries не считаются второй раз.

Каждый trial180s wall:165s work+15s teardown. Восемь окон — максимум1440s (24min), не прогноз скорости. VFS gate cap1073741824 на пару; reference — семь фиксированных bodies без retry. Header/TCP/Telegram overhead не входит в file-body cap.

File-body cap не равен Telegram wire traffic: headers, TCP retransmissions, Telegram-side prefetch/retries и metadata API учитываются отдельно или unavailable. Не обещается строгая8GiB граница физического Telegram traffic.

## VFS, storage и cache proof

Только native `/usr/bin/rclone`, закреплённый по SHA-256 из provenance. Он отличается от checkout: runtime v1.75.4-homecloud.2, checkout v1.76.0; source/runtime equivalence не утверждается.

Для каждой пары отдельный owned private read-only mount/cache: full cache, write-back24h, buffer16M, chunk4M×4, read-ahead128M. ChangeNotify отключён только у тестового mount. Authenticated loopback gate разрешает content только одного закреплённого ID; mutation/foreign content запрещены. RCLONE_* overrides удалены, API/upload hosts направлены на gate.

После cold sequence локально сверяются SHA-256 только семи samples собственного backing file. Второй sequence — sampled-cache replay: полные тела должны совпадать с references, cache state=sampled-present, cache-hit source unmeasured. Новые origin requests не скрываются и не превращают replay в strict-origin-idle PASS: phase=cache-replay-origin-active либо cache-replay-no-new-origin. Последний означает только отсутствие новых admissions, не отсутствие in-flight traffic. Причина downloader остаётся unknown; whole-film hash/residency не заявляется. Strict fixture warm criterion не меняется.

Cold означает только пустой собственный VFS cache на старте sequence. Reference/HTTP могли прогреть server/OS/Telegram caches; последующие ranges могут использовать read-ahead. Buffer residency, server/global cache state и origin attribution остаются unknown. Ничего глобально не очищается.

Private caches находятся на tmpfs: шесть новых пар могут удержать до6GiB additional RAM/swap payload, плюс buffers/metadata. Logical sparse file sizes достигают156578697216 bytes. Только sampled spans читаются локально; full-film scan/preallocation не выполняется. Старые caches/receipts сохраняются. ENOSPC/ошибка означает остановку, не fallback/cleanup.

## Background и public evidence

Read-only sampler существующего Plex `/status/sessions` получает initial snapshot, затем не чаще одного serial poll в секунду. Каждый запрос ограничен2s и1MiB body; redirects/proxy запрещены. Final cancellation snapshot может иметь Plex unavailable. API latency может уменьшить частоту sampling.

Private JSONL содержит только агрегаты session count/transcode modes, cumulative host CPU jiffies, RSS/I/O собственного controller и owned mount. Недоступные метрики имеют available=false; CPU counters не выдаются за utilization. Network/production-process counters и manual frames остаются unavailable. Tokens, названия, пути, raw session IDs не входят в public CSV.

Canonical cache vector содержит requested/observed/proof/reason для client, plex, vfs_data, vfs_buffer, os, teldrive, telegram, catalog. Unknown/not-applicable сохраняются. Background IDs — opaque ссылки на private receipts.

CSV содержит actual integer bytes/ns, отдельные operation/summary/trial rows, outcomes и termination receipt. Terminal trial row — единственный aggregate debit; summary не суммируется повторно. Failures сохраняются. Median/p95 с n и censoring рассчитываются позже; эта серия не утверждает numerical targets.

## Config и approval

Один standard-library CLI существующего TelDrive module, без новых dependencies/services. Private config0600, canonical parent0700 вне checkout. measurement.media задаёт borrowed target; layer=reference|http|vfs. Separate borrowed-media-range-reference-v1 artifact с owned_remote=false не является owned transfer manifest.

Восемь exact configs фиксируются до нагрузки. Per-attempt private approval: explicit approved b0-r11/profiles-r3, SHA-256 protocol/provenance/config bytes, один attempt ID, byte_limit8589934592, deadline_ns180000000000. Active-trial lock/one-shot claims сохраняются. /gsd-execute-phase сам по себе не заменяет этот live gate.

Исполняемый candidate уже проверен:172 race tests PASS,9.64s wall. Повторять неизменные offline tests не требуется. Root-reviewed bounded trace сохраняет numeric request/range/phase evidence. Подробности .planning/debug/vfs-origin-evidence.md и approved Plan01-02 amendment.

## Диагностический receipt и допустимые выводы

Private0600 vfs-origin.json после teardown содержит максимум512 numeric events: phase boundaries, request-start, response и request-end с unique request IDs, byte ranges, monotonic ns, counters и fixed outcomes. Request admission/phase boundary имеют один mutex order. Нет raw headers, URL, file IDs, names, ETags, keys, paths или body bytes.

Dropped>0, Active>0 либо Stopped=false означают incomplete causal evidence, не отсутствие traffic. Для зачёта новой representative пары root требует полный private receipt и verified termination; иначе coverage остаётся incomplete, даже если sampled тела совпали. Receipt-write failure не превращается в PASS.

Receipt различает cold completion и новое admission в replay, но не доказывает downloader intent. Новая серия не пытается исправить production prefetch, отключить read-ahead или добиться idle. Root проверяет completeness и конкретные sampled conditions, не сравнивает их как strict warm с historical trials.

## Предыдущие evidence и remaining gates

До r8: tracer/fixture controls11 actual attempts,10 PASS/1 retained FAIL,412876800 file-body bytes. Четыре owned remote32MiB fixtures и caches сохранены для B7.

b0-r8:2 reference captures и6 HTTP repetitions PASS; media-vfs-normal-a-01 FAIL, vfs-warm-origin-read. Все9 terminal rows reserved0/termination verified. VFS ingress67175208 bytes; cold/warm logical sequences3407872 bytes каждая, cold/reference/cache samples совпали. Warm proof invalidated; не заявляется corruption. Пять последующих VFS attempts не запускались. Command wall15.46s. Всего20 actual attempts,18 PASS/2 retained FAIL,507314984 file-body bytes. Available Plex background snapshots показывали0 sessions; это не playback test.

Approved protocol hashes: r5 `34fdb2938f4f9bc371418ec2ba53a605da449ddbfe41aad0aff72bc8b29f0112`; r6 `77afc97252c2ab431137c29420a994413a355e0f413ffda1c3f5704cc11d7b8e`; r7 `6d55f142e175fd323d5247f6f77f92d2161a70f60026641a6cb641b5a2080a76`; r8 `db6684b2c326ecc03d335c8fda3e6893d9bb2c216ec962ad4d2948b63dbbd6db`. Exact snapshots/decisions сохранены приватно; historical CSV не переписывается. Все прежние series approvals потрачены; continuation требует нового явного решения.

Phase01 остаётся1/4 plans complete. Representative HTTP samples получены, original VFS warm cells остаются incomplete. Нужны завершённые VFS pairs, deferred real Plex/manual overlap и evidence-linked numerical-target approval. NOT-RUN/FAIL не становится PASS.

Источники: Phase01 plans/CONTEXT; b0-provenance.md; local API raw.go/contentETag contract; rclone-enchanced/vfs/vfscache/item.go:234–295 (checkout only). Rclone flags ранее сверены через Context7 с https://github.com/rclone/rclone/blob/v1.76.0/docs/content/docs.md; runtime mismatch остаётся явным.

## Execution receipt (not additional authority)

Ранее approve_b0_r9_vfs_continuation разрешил frozen snapshot SHA-2566aa572e8ecb4ed4588f2a1e9b772b46e4830e7d06309262f494bf0f8a2b5edb2. Reference2 PASS; first VFS FAIL vfs-warm-origin-read,134284072 bytes,1997483120ns, reserved0/termination verified. Пять поздних pairs не запускались; command wall5.83s. Общий retained live debit648414800 bytes,23 actual attempts,20 PASS/3 FAIL.

Исторические r5–r9 approvals были потрачены; r10 затем отдельно утверждён и исполнен, как записано ниже. Historical failures и CSV не переписываются. Production/Plex/manual playback/report/target gates не меняются.

## r10 result and subsequent acceptance amendment

Explicit approve_b0_r10_instrumented_diagnostic bound snapshot SHA-25680baaab27c3b51fea81f4f04ed5f4e90b8e776d37d15ac0789a94e3b1c34b681. Reference PASS3407872 bytes; VFS FAIL vfs-warm-origin-read84968232 bytes; both reserved0/termination verified. Command wall1.95s. Cumulative production-facing bodies736790904;25 actual attempts,21 PASS/4 retained FAIL.

Trace completeness:79 events,24 requests, zero drops, no active requests after successful stop. Five cold requests active at warm boundary; eight new4MiB warm requests outside all attested samples. No sampled-byte mismatch. Exact downloader trigger remains unknown.

User explicitly selected revise_to_sample_warm_prefetch_explicit. For future borrowed-media trials, acceptance is sampled-cache replay with separate origin-activity evidence, not a claim of origin-idle/full-film warm. New phase labels cache-replay-origin-active / cache-replay-no-new-origin preserve unknown cache-hit source and in-flight state. Generated-fixture strict warm behavior stays unchanged. Plan01-02 contains the full accepted contract.

Repaired policy and receipt collector:172 race tests PASS,9.64s wall. Historical failures stay FAIL; no live run occurred under this revised contract. All r5–r10 payload authority is spent. A new finite protocol must precede future media reads; Plex remains existing API/manual NOT-RUN.

## r11 execution receipt

Explicit approve_b0_r11_sampled_replay bound snapshot SHA-2569b7200bb19b9b807adfa747c8a5f5a39f7fea6b08d0a2811ab7a484e1b24c0a9. All eight IDs ran once, exit0; command wall sum7.434s. Six VFS replays sampled-present/origin-active; all reference/body/sample hashes matched and traces Dropped0/Active0/Stopped=true. Every terminal reserve0/termination verified.

New observed forwarded bodies563186040 bytes; ledger debit563218808. Cumulative observed1299976944, debit1300009712 across33 actual attempts:29 PASS/4 retained FAIL. Upstream-read/debit and forwarded-write boundaries remain separate; heavy-01 differs by32768 bytes. Full actual tables in01-02-SUMMARY.md, no historical row rewritten.

Plan01-02 complete only. Existing Plex background sessions do not prove original-quality playback. Manual Plan01-03 and report/target Plan01-04 remain open; all r11 authority is now spent. No production or source changes, installation, cleanup or commit.
