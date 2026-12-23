#!/usr/bin/env bash
# Manifest-bound cleanup for B7. The manifest is the sole deletion authority:
# only exact, validated paths and names listed in it are removed. A path is
# refused when it equals, contains or lies in a release input, the media root or
# the VFS cache, or when a mount is on or below it.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd -- "$SCRIPT_DIR/../.." && pwd)"

# shellcheck source=../b6/lib.sh
source "$SCRIPT_DIR/../b6/lib.sh"

PRIVATE_ROOT="${B7_PRIVATE_DIR:-$HOME/.local/state/teldrive-b7}"
B6_ROOT="${B6_PRIVATE_DIR:-$HOME/.local/state/teldrive-b6}"
MEDIA_ROOT="${B7_MEDIA_ROOT:-}"
VFS_CACHE="${B7_VFS_CACHE:-}"

MANIFEST=""
OUT=""
MODE=""
RELEASE_INPUTS=()

usage() {
  cat >&2 <<'EOF'
usage: cleanup-check.sh --manifest PATH (--dry-run|--execute) [--out DIR]
       cleanup-check.sh --collect [--manifest PATH] [--out DIR] [--release-input PATH ...]
       cleanup-check.sh --self-test
  --collect   list every b7-* and __teldrive_audit_* directory of the private root in a new manifest
  --dry-run   check the manifest, delete nothing
  --execute   delete the listed directories with everything in them, also dumps: move out what you
              want to keep, or remove the directory from the manifest
  --out DIR   directory (new or 0700) for a new receipt or manifest; an existing one is not replaced
B7_MEDIA_ROOT and B7_VFS_CACHE name the existing media root and VFS cache that must stay unchanged.
EOF
  exit 2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --manifest) [[ $# -ge 2 ]] || usage; MANIFEST="$2"; shift 2 ;;
    --out) [[ $# -ge 2 ]] || usage; OUT="$2"; shift 2 ;;
    --collect) MODE=collect; shift ;;
    --dry-run) MODE=dry-run; shift ;;
    --execute) MODE=execute; shift ;;
    --self-test) MODE=self-test; shift ;;
    --release-input) [[ $# -ge 2 ]] || usage; RELEASE_INPUTS+=("$2"); shift 2 ;;
    -h|--help) usage ;;
    *) echo "cleanup: unknown argument: $1" >&2; usage ;;
  esac
done

fail() { printf 'cleanup: %s\n' "$*" >&2; exit 1; }

private_root_abs() { (cd -- "$PRIVATE_ROOT" 2>/dev/null && pwd) || printf '%s\n' "$PRIVATE_ROOT"; }

# Refuse PATH when it is, lies in or contains the directory PROTECTED. Compared
# by identity, so that a bind mount of the same directory counts as well.
refuse_overlap() {
  local path="$1" protected="$2" token="$3" dir="$1" found
  while [[ ! "$dir" -ef "$protected" ]]; do
    [[ "$dir" != / ]] || break
    dir="$(dirname -- "$dir")"
  done
  [[ ! "$dir" -ef "$protected" ]] || fail "$token"
  [[ -e "$path" ]] || return 0
  found="$(find "$path" -samefile "$protected" -print -quit)" || fail "path-not-readable"
  [[ -z "$found" ]] || fail "$token"
}

# Refuse PATH when a mount is on or below it, or between it and ROOT. Reads the
# format of /proc/self/mountinfo, which escapes blanks as octal numbers.
refuse_mounts() {
  local path="$1" root="$2" mount
  while read -r _ _ _ _ mount _; do
    printf -v mount '%b' "$mount"
    [[ "$mount/" != "$path"/* ]] || fail "mount-refused"
    [[ "$mount" != "$root"/* || "$path" != "$mount"/* ]] || fail "mount-refused"
  done
}

# Refuse wildcard, outside-root, mounted, media, cache, and release-input paths.
validate_path() {
  local p="$1" root="$2"
  local rp
  [[ -n "$p" ]] || fail "empty-path"
  [[ "$p" != *'*'* && "$p" != *'?'* && "$p" != *'['* ]] || fail "wildcard-owned-path"
  [[ "$p" == /* ]] || fail "path-not-absolute"
  rp="$(realpath -m -- "$p")"
  root="$(realpath -m -- "$root")"
  [[ "$rp" == "$root"/* ]] || fail "path-outside-private-root"
  refuse_mounts "$rp" "$root" </proc/self/mountinfo || fail "mounts-unknown"
  refuse_overlap "$rp" "$MEDIA_ROOT" "media-path-refused"
  refuse_overlap "$rp" "$VFS_CACHE" "cache-path-refused"
  local rel
  for rel in "${RELEASE_INPUTS[@]}"; do
    rel="$(realpath -m -- "$rel")"
    if [[ "$rp" == "$rel" || "$rp" == "$rel"/* || "$rel" == "$rp"/* ]]; then
      fail "release-input-protected"
    fi
  done
}

validate_name() {
  local n="$1"
  [[ "$n" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]] || fail "invalid-name"
  [[ "$n" == b7-* ]] || fail "name-not-owned"
}

inventory() {
  local p="$1" depth="$2"
  if [[ ! -e "$p" ]]; then printf 'absent\n'; return; fi
  find "$p" -maxdepth "$depth" -printf '%P\t%s\t%T@\n' 2>/dev/null | LC_ALL=C sort | sha256sum | cut -d' ' -f1
}

collect_release_inputs() {
  local out=()
  local cand="$B6_ROOT/b7-candidate-2"
  if [[ -d "$cand" ]]; then
    while IFS= read -r p; do out+=("$p"); done < <(find "$cand" -maxdepth 1 -type d -name 'snapshot-*' -printf '%p/manifest.txt\n%p/snapshot.sha256\n')
    while IFS= read -r p; do out+=("$p"); done < <(find "$cand" -maxdepth 3 \( -path '*/work-*/receipt.json' -o -path '*/work-*/out1/teldrive' -o -path '*/work-*/out1/rclone' \) -print)
  fi
  while IFS= read -r p; do out+=("$p"); done < <(find "$PRIVATE_ROOT" -maxdepth 2 \( -path '*/vuln-*/summary.txt' -o -path '*/schema-compat-*/receipt.json' \) -print 2>/dev/null)
  printf '%s\n' "${out[@]}"
}

write_manifest() {
  local out="$1" run_id="$2" ns="$3"
  local containers_json networks_json mounts_json dirs_json audit_json release_json
  containers_json="$(docker ps -a --filter 'name=^b7-' --format '{{.Names}}' 2>/dev/null | jq -R . | jq -s .)"
  networks_json="$(docker network ls --filter 'name=^b7-' --format '{{.Name}}' 2>/dev/null | jq -R . | jq -s .)"
  mounts_json='[]'
  dirs_json="$(find "$PRIVATE_ROOT" -mindepth 1 -maxdepth 1 -type d -name 'b7-*' -print 2>/dev/null | jq -R . | jq -s .)"
  audit_json="$(find "$PRIVATE_ROOT" -mindepth 1 -maxdepth 1 -type d -name '__teldrive_audit_*' -print 2>/dev/null | jq -R . | jq -s .)"
  release_json="$(printf '%s\n' "${RELEASE_INPUTS[@]}" | jq -R . | jq -s .)"
  umask 077
  jq -n --arg run "$run_id" --arg ns "$ns" \
    --argjson containers "$containers_json" --argjson networks "$networks_json" \
    --argjson mounts "$mounts_json" --argjson dirs "$dirs_json" \
    --argjson audit "$audit_json" --argjson release "$release_json" \
    --arg media "$MEDIA_ROOT" \
    '{run_id:$run, namespace:$ns, containers:$containers, networks:$networks,
      mountpoints:$mounts, work_dirs:$dirs, audit_dirs:$audit, file_ids:[],
      release_inputs:$release, readonly_media_root:$media}' >"$out"
  chmod 0600 "$out"
}

load_manifest() {
  [[ -f "$MANIFEST" ]] || fail "manifest-missing"
  [[ ! -L "$MANIFEST" ]] || fail "manifest-symlink"
  local mode; mode="$(stat -c '%a' "$MANIFEST")"
  [[ "$mode" == "600" ]] || fail "manifest-permissions"
  jq -e . "$MANIFEST" >/dev/null || fail "manifest-invalid-json"
  mapfile -t RELEASE_INPUTS < <(jq -r '.release_inputs[]' "$MANIFEST")
  [[ ${#RELEASE_INPUTS[@]} -gt 0 ]] || fail "release-inputs-required"
}

validate_manifest() {
  local root names paths p; root="$(private_root_abs)"
  names="$(jq -r '.containers[], .networks[]' "$MANIFEST")" || fail "manifest-incomplete"
  paths="$(jq -r '.mountpoints[], .work_dirs[], .audit_dirs[]' "$MANIFEST")" || fail "manifest-incomplete"
  while IFS= read -r p; do [[ -z "$p" ]] || validate_name "$p"; done <<<"$names"
  while IFS= read -r p; do [[ -z "$p" ]] || validate_path "$p" "$root"; done <<<"$paths"
  local rel
  for rel in "${RELEASE_INPUTS[@]}"; do
    [[ "$rel" == /* ]] || fail "release-input-not-absolute"
  done
}

receipt() {
  local outcome="$1" out="$2"
  local remaining; remaining="$(jq -r '.mountpoints[], .work_dirs[], .audit_dirs[]' "$MANIFEST" | while IFS= read -r p; do if [[ -e "$p" ]]; then printf '%s\n' "$p"; fi; done | jq -R . | jq -s .)"
  local present=true p
  for p in "${RELEASE_INPUTS[@]}"; do [[ -e "$p" ]] || present=false; done
  umask 077
  jq -n --arg outcome "$outcome" --argjson remaining "$remaining" --argjson present "$present" \
    --argjson cache_unchanged "$CACHE_UNCHANGED" --argjson media_unchanged "$MEDIA_UNCHANGED" \
    --argjson deleted_containers "$DELETED_CONTAINERS" --argjson deleted_networks "$DELETED_NETWORKS" \
    --argjson deleted_paths "$DELETED_PATHS" \
    '{outcome:$outcome, deleted:{containers:$deleted_containers, networks:$deleted_networks, paths:$deleted_paths},
      remaining:$remaining, release_inputs_present:$present,
      cache_inventory_unchanged:$cache_unchanged, media_unchanged:$media_unchanged}' >"$out/receipt.json"
  chmod 0600 "$out/receipt.json"
}

run_cleanup() {
  local execute="$1" out="$2"
  load_manifest
  validate_manifest
  b6_ensure_private_dir "$out"
  [[ ! -e "$out/receipt.json" && ! -L "$out/receipt.json" ]] || fail "receipt-exists"
  local before_cache before_media
  before_cache="$(inventory "$VFS_CACHE" 2)"
  before_media="$(inventory "$MEDIA_ROOT" 1)"
  DELETED_CONTAINERS=0; DELETED_NETWORKS=0; DELETED_PATHS=0
  if [[ "$execute" == true ]]; then
    local n
    while IFS= read -r n; do
      [[ -n "$n" ]] || continue
      docker rm -f "$n" >/dev/null 2>&1 || fail "container-remove-failed"
      DELETED_CONTAINERS=$((DELETED_CONTAINERS + 1))
    done < <(jq -r '.containers[]' "$MANIFEST")
    while IFS= read -r n; do
      [[ -n "$n" ]] || continue
      docker network rm "$n" >/dev/null 2>&1 || fail "network-remove-failed"
      DELETED_NETWORKS=$((DELETED_NETWORKS + 1))
    done < <(jq -r '.networks[]' "$MANIFEST")
    local p
    while IFS= read -r p; do
      [[ -n "$p" ]] || continue
      validate_path "$p" "$(private_root_abs)"
      rm -rf --one-file-system -- "$p" || fail "path-remove-failed"
      DELETED_PATHS=$((DELETED_PATHS + 1))
    done < <(jq -r '.mountpoints[], .work_dirs[], .audit_dirs[]' "$MANIFEST")
    [[ -z "$(docker ps -a --filter 'name=^b7-' --format '{{.Names}}')" ]] || fail "b7-container-remains"
    [[ -z "$(docker network ls --filter 'name=^b7-' --format '{{.Name}}')" ]] || fail "b7-network-remains"
  else
    DELETED_CONTAINERS=0; DELETED_NETWORKS=0; DELETED_PATHS=0
  fi
  local after_cache after_media
  after_cache="$(inventory "$VFS_CACHE" 2)"
  after_media="$(inventory "$MEDIA_ROOT" 1)"
  CACHE_UNCHANGED=false; [[ "$before_cache" == "$after_cache" ]] && CACHE_UNCHANGED=true
  MEDIA_UNCHANGED=false; [[ "$before_media" == "$after_media" ]] && MEDIA_UNCHANGED=true
  [[ "$CACHE_UNCHANGED" == true ]] || fail "cache-changed"
  [[ "$MEDIA_UNCHANGED" == true ]] || fail "media-changed"
  local outcome=PASS
  if [[ "$execute" != true ]]; then outcome=DRY-RUN; fi
  receipt "$outcome" "$out"
  printf 'cleanup: %s containers=%s networks=%s paths=%s release_inputs_present=%s cache_unchanged=%s media_unchanged=%s\n' \
    "$outcome" "$DELETED_CONTAINERS" "$DELETED_NETWORKS" "$DELETED_PATHS" "$(jq -r .release_inputs_present "$out/receipt.json")" "$CACHE_UNCHANGED" "$MEDIA_UNCHANGED"
}

self_test() {
  local tmp; tmp="$(mktemp -d "${TMPDIR:-/tmp}/b7-cleanup-self.XXXXXX")"
  trap 'rm -rf -- "$tmp"' RETURN
  local root="$tmp/root"; mkdir -p "$root"; chmod 700 "$root"
  local rel="$tmp/release/receipt.json"; mkdir -p "$tmp/release"; : >"$rel"; chmod 600 "$rel"
  mkdir "$tmp/cache" "$tmp/media" "$root/media"
  local ok=0
  expect_fail() {
    local label="$1" want="$2" got; shift 2
    if got="$("$@" 2>&1)" || [[ "$got" != *"$want"* ]]; then echo "self-test: FAIL expected $label: $got" >&2; ok=1; else echo "self-test: PASS $label"; fi
  }
  mkmanifest() {
    local path="$1" workdir="$2" release="$3"
    jq -n --arg p "$workdir" --arg rel "$release" \
      '{run_id:"x",namespace:"n",containers:[],networks:[],mountpoints:[],work_dirs:[$p],audit_dirs:[],file_ids:[],release_inputs:[$rel],readonly_media_root:"media"}' >"$path"
    chmod 600 "$path"
  }
  local m
  m="$tmp/m-wildcard.json"; mkmanifest "$m" "$root/*" "$rel"
  expect_fail wildcard wildcard-owned-path env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o1"
  m="$tmp/m-outside.json"; mkmanifest "$m" "/tmp/not-here" "$rel"
  expect_fail outside path-outside-private-root env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o2"
  m="$tmp/m-media.json"; mkmanifest "$m" "$root/media/film" "$rel"
  expect_fail media media-path-refused env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$root/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o3"
  m="$tmp/m-release.json"; mkmanifest "$m" "$tmp/release" "$rel"
  expect_fail release_descendant path-outside-private-root env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o4"
  m="$tmp/m-empty.json"; jq -n --arg p "$root/owned" '{run_id:"x",namespace:"n",containers:[],networks:[],mountpoints:[],work_dirs:[$p],audit_dirs:[],file_ids:[],release_inputs:[],readonly_media_root:"media"}' >"$m"; chmod 600 "$m"
  expect_fail empty_release release-inputs-required env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o5"
  m="$tmp/m-root.json"; mkmanifest "$m" "$root" "$rel"
  expect_fail private_root path-outside-private-root env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o7"
  m="$tmp/m-name.json"; mkmanifest "$m" "$root/owned" "$rel"; jq '.containers=["teldrive"]' "$m" >"$m.new"; cat "$m.new" >"$m"
  expect_fail foreign_container name-not-owned env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o8"
  # dry-run must not delete
  local owned="$root/owned"; mkdir -p "$owned"; chmod 700 "$owned"; : >"$owned/keep"
  m="$tmp/m-owned.json"; mkmanifest "$m" "$owned" "$rel"
  B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" B7_VFS_CACHE="$tmp/cache" \
    "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o6" >/dev/null
  if [[ -e "$owned/keep" ]]; then echo "self-test: PASS dry-run-nondestructive"; else echo "self-test: FAIL dry-run deleted" >&2; ok=1; fi

  # Real deletions, with a docker that knows no container.
  mkdir "$tmp/bin"; printf '#!/bin/sh\n' >"$tmp/bin/docker"; chmod 700 "$tmp/bin/docker"
  check() {
    local manifest="$1" out="$2"; shift 2
    env PATH="$tmp/bin:$PATH" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_VFS_CACHE="$tmp/cache" B7_MEDIA_ROOT="$tmp/media" "$@" \
      "$SCRIPT_DIR/cleanup-check.sh" --manifest "$manifest" --execute --out "$out"
  }
  local dir case_ var want data
  while read -r case_ var data dir want; do
    mkdir -p "$root/$data"; echo unsent >"$root/$data/file"
    m="$tmp/m-$case_.json"; mkmanifest "$m" "$root/$dir" "$rel"
    expect_fail "$case_" "$want" check "$m" "$tmp/o-$case_" "$var=$root/$data"
    if [[ ! -s "$root/$data/file" ]]; then echo "self-test: FAIL $case_ deleted the file" >&2; ok=1; fi
  done <<'EOF_CASES'
cache-inside B7_VFS_CACHE b7-a/vfs/cache b7-a cache-path-refused
cache-equal B7_VFS_CACHE b7-b b7-b cache-path-refused
cache-around B7_VFS_CACHE b7-c b7-c/vfs cache-path-refused
cache-around-missing B7_VFS_CACHE b7-c b7-c/gone cache-path-refused
media-inside B7_MEDIA_ROOT b7-d/films b7-d media-path-refused
EOF_CASES
  # A path with a space must be validated as one path.
  mkdir -p "$root/b7-e f/cache"; : >"$root/b7-e f/cache/file"
  m="$tmp/m-space.json"; mkmanifest "$m" "$root/b7-e f" "$rel"
  expect_fail space cache-path-refused check "$m" "$tmp/o-space" B7_VFS_CACHE="$root/b7-e f/cache"
  expect_fail missing_cache vfs-cache-missing check "$tmp/m-owned.json" "$tmp/o-typo" B7_VFS_CACHE="$tmp/typo"
  expect_fail missing_media media-root-missing check "$tmp/m-owned.json" "$tmp/o-typo" B7_MEDIA_ROOT="$tmp/typo"
  mkdir -m 700 "$tmp/o-used"; echo keep >"$tmp/o-used/receipt.json"
  expect_fail used_output receipt-exists check "$tmp/m-owned.json" "$tmp/o-used"
  if [[ "$(cat "$tmp/o-used/receipt.json")" != keep || ! -e "$owned/keep" ]]; then echo "self-test: FAIL used output changed" >&2; ok=1; fi
  mkdir -m 755 "$tmp/o-open"
  expect_fail open_output out-dir-permissions check "$tmp/m-owned.json" "$tmp/o-open"

  printf '1 0 8:1 / / rw - ext4 x rw\n2 1 8:1 /films /r/b7\\040a/films rw - ext4 x rw\n3 1 8:2 / /r/disk rw - ext4 y rw\n' >"$tmp/mounts"
  for dir in "/r/b7 a" "/r/b7 a/films" "/r/b7 a/films/x" /r/disk/b7-x; do
    expect_fail "mount $dir" mount-refused bash -c "$(declare -f fail refuse_mounts); refuse_mounts \"\$1\" /r" _ "$dir" <"$tmp/mounts"
  done
  if (refuse_mounts "/r/b7 b" /r <"$tmp/mounts"); then echo "self-test: PASS no mount"; else echo "self-test: FAIL free path refused" >&2; ok=1; fi

  if check "$tmp/m-owned.json" "$tmp/o-execute" >/dev/null && [[ ! -e "$owned" && "$(jq -r '.outcome, .deleted.paths' "$tmp/o-execute/receipt.json" | tr '\n' ' ')" == "PASS 1 " ]]; then
    echo "self-test: PASS execute"
  else
    echo "self-test: FAIL execute" >&2; ok=1
  fi
  [[ "$ok" -eq 0 ]] || { echo "self-test: FAIL" >&2; return 1; }
  echo "self-test: PASS"
}

case "$MODE" in
  self-test) self_test ;;
  collect)
    [[ -n "$MEDIA_ROOT" ]] || fail "media-root-required"
    [[ ${#RELEASE_INPUTS[@]} -gt 0 ]] || mapfile -t RELEASE_INPUTS < <(collect_release_inputs)
    [[ ${#RELEASE_INPUTS[@]} -gt 0 ]] || fail "release-inputs-required"
    OUT="${OUT:-$PRIVATE_ROOT/cleanup-manifest-$(date -u +%Y%m%dT%H%M%SZ)}"
    b6_ensure_private_dir "$OUT"
    MANIFEST="$OUT/manifest.json"
    [[ ! -e "$MANIFEST" && ! -L "$MANIFEST" ]] || fail "manifest-exists"
    write_manifest "$MANIFEST" "$(date -u +%Y%m%dT%H%M%SZ)-$$" "__teldrive_audit_b7_$(date -u +%Y%m%d%H%M%S)_"
    printf 'cleanup: manifest %s\n' "$MANIFEST"
    ;;
  dry-run|execute)
    [[ -n "$MANIFEST" ]] || usage
    [[ -n "$MEDIA_ROOT" ]] || fail "media-root-required"
    [[ -n "$VFS_CACHE" ]] || fail "vfs-cache-required"
    # A misspelled path would protect nothing.
    [[ -d "$MEDIA_ROOT" ]] || fail "media-root-missing"
    [[ -d "$VFS_CACHE" ]] || fail "vfs-cache-missing"
    OUT="${OUT:-$PRIVATE_ROOT/cleanup-$(date -u +%Y%m%dT%H%M%SZ)}"
    if [[ "$MODE" == execute ]]; then run_cleanup true "$OUT"; else run_cleanup false "$OUT"; fi
    ;;
  *) usage ;;
esac
