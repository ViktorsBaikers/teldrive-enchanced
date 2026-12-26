#!/usr/bin/env bash
# Manifest-bound cleanup for B7. The manifest is the sole deletion authority:
# only exact, validated paths and names listed in it are removed. A path is
# refused when it is not a b7-* or __teldrive_audit_* directory of the private
# root, when it equals, contains or lies in a release input, the output, the
# media root or the VFS cache (links resolved), or when a mount is on or below it.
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
declare -A CACHE_DIRS=() MEDIA_DIRS=()
PATHS=()

usage() {
  cat >&2 <<'EOF'
usage: cleanup-check.sh --manifest PATH (--dry-run|--execute) [--out DIR]
       cleanup-check.sh --collect [--manifest PATH] [--out DIR] [--release-input PATH ...]
       cleanup-check.sh --self-test
  --collect   list every b7-* and __teldrive_audit_* directory of the private root in a new manifest
  --dry-run   check the manifest and print what --execute would delete; delete nothing
  --execute   delete the listed directories with everything in them, also dumps: move out what you
              want to keep, or remove the directory from the manifest. First prints every directory
              with its size and the database dumps found in it
  --out DIR   directory (new or 0700) for a new receipt or manifest; an existing one is not replaced
B7_MEDIA_ROOT and B7_VFS_CACHE name the existing media root and VFS cache that must stay unchanged.
B7_VFS_CACHE is the --cache-dir of rclone (default ~/.cache/rclone), not the vfs directory in it.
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

# Print the mounts below the directories given, each ended by a zero byte. Reads
# the format of /proc/self/mountinfo.
mounts_below() {
  local mount dir
  while read -r _ _ _ _ mount _; do
    printf -v mount '%b' "$mount"
    for dir; do [[ "$mount" != "$dir"/* ]] || printf '%s\0' "$mount"; done
  done
}

# Note where the media root and the cache really are. Links and mounts at any
# depth of the cache may lead elsewhere, also one behind the other. Called again
# before each deletion; places found earlier stay protected.
resolve_protected() {
  local dir found dirs
  local -A seen=()
  dir="$(realpath -e -- "$MEDIA_ROOT" 2>/dev/null)" || fail "media-root-missing"
  MEDIA_DIRS["$dir"]=1
  dir="$(realpath -e -- "$VFS_CACHE" 2>/dev/null)" || fail "vfs-cache-unresolved"
  found=("$dir")
  while [[ ${#found[@]} -gt 0 ]]; do
    dirs=()
    for dir in "${found[@]}"; do
      [[ -z "${seen["$dir"]+x}" ]] || continue
      seen["$dir"]=1; CACHE_DIRS["$dir"]=1
      # Everything of the private root is in there. Do not search a whole disk first.
      [[ "$ROOT/" != "${dir%/}"/* ]] || fail "cache-path-refused"
      [[ ! -d "$dir" ]] || dirs+=("$dir")
    done
    [[ ${#dirs[@]} -gt 0 ]] || break
    mapfile -d '' -t found < <(find "${dirs[@]}" -ignore_readdir_race -type l -exec realpath -ez -- {} + 2>/dev/null &&
      mounts_below "${dirs[@]}" </proc/self/mountinfo)
    wait "$!" || fail "vfs-cache-unresolved"
  done
}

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

# Refuse wildcard, outside-root, mounted, media, cache, output, release-input and
# foreign paths. Sets VALID_PATH to the path without links, the one to delete.
validate_path() {
  local p="$1" root="$2"
  local rp dir
  [[ -n "$p" ]] || fail "empty-path"
  [[ "$p" != *'*'* && "$p" != *'?'* && "$p" != *'['* ]] || fail "wildcard-owned-path"
  [[ "$p" == /* ]] || fail "path-not-absolute"
  [[ ! -L "$p" ]] || fail "path-is-link"
  rp="$(realpath -m -- "$p")"
  [[ "$rp" == "$root"/* ]] || fail "path-outside-private-root"
  refuse_mounts "$rp" "$root" </proc/self/mountinfo || fail "mounts-unknown"
  resolve_protected
  for dir in "${!MEDIA_DIRS[@]}"; do refuse_overlap "$rp" "$dir" "media-path-refused"; done
  for dir in "${!CACHE_DIRS[@]}"; do refuse_overlap "$rp" "$dir" "cache-path-refused"; done
  for dir in "${RELEASE_INPUTS[@]}"; do refuse_overlap "$rp" "$dir" "release-input-protected"; done
  for dir in "$OUT" "$MANIFEST"; do refuse_overlap "$rp" "$dir" "output-path-refused"; done
  dir="${rp#"$root"/}"
  [[ "$dir" == b7-* || "$dir" == __teldrive_audit_* ]] || fail "path-not-owned"
  VALID_PATH="$rp"
}

validate_name() {
  local n="$1"
  [[ "$n" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]] || fail "invalid-name"
  [[ "$n" == b7-* ]] || fail "name-not-owned"
}

inventory() {
  local depth="$1" p; shift
  for p in "$@"; do
    [[ -e "$p" ]] || { printf 'absent\n'; continue; }
    find "$p" -maxdepth "$depth" -printf '%P\t%s\t%T@\n' 2>/dev/null | LC_ALL=C sort || fail "inventory-failed"
  done | sha256sum | cut -d' ' -f1
}

# Files below the directory $1 that look like database dumps, by name or by their first bytes.
list_dumps() {
  { find "$1" -type f \( -iname '*.sql' -o -iname '*.sql.*' -o -iname '*.dump' -o -iname '*.dump.*' -o -iname '*.pgdump' \) -print
    find "$1" -type f -exec head -v -c 200 -- {} + | tr -d '\0' |
      LC_ALL=C awk '/^==> .* <==$/ { file = substr($0, 5, length($0) - 8) } /PostgreSQL database (cluster )?dump|^PGDMP/ { print file }'
  } | LC_ALL=C sort -u
}

announce() {
  local p bytes dumps dump
  printf 'cleanup: directories to delete with everything in them:\n'
  for p in "${PATHS[@]}"; do
    if [[ ! -e "$p" ]]; then printf 'cleanup: path %q absent\n' "$p"; continue; fi
    bytes="$(du -sb -- "$p" | cut -f1)" || fail "path-not-readable"
    printf 'cleanup: path %q bytes=%s\n' "$p" "$bytes"
    dumps="$(list_dumps "$p")" || fail "path-not-readable"
    while IFS= read -r dump; do
      [[ -z "$dump" ]] || printf 'cleanup:   dump %q bytes=%s\n' "$dump" "$(stat -c %s -- "$dump")"
    done <<<"$dumps"
  done
}

# From inside the real parent, so that a link put there after the check is not followed.
delete_path() (
  cd -P -- "$(dirname -- "$1")" && [[ "$PWD/$(basename -- "$1")" == "$1" ]] || fail "path-changed"
  rm -rf --one-file-system -- "./$(basename -- "$1")" || fail "path-remove-failed"
)

collect_release_inputs() {
  local out=()
  local cand="$B6_ROOT/b7-candidate-2"
  if [[ -d "$cand" ]]; then
    while IFS= read -r p; do out+=("$p"); done < <(find "$cand" -maxdepth 1 -type d -name 'snapshot-*' -printf '%p/manifest.txt\n%p/snapshot.sha256\n')
    while IFS= read -r p; do out+=("$p"); done < <(find "$cand" -maxdepth 3 \( -path '*/work-*/receipt.json' -o -path '*/work-*/out1/teldrive' -o -path '*/work-*/out1/rclone' \) -print)
  fi
  while IFS= read -r p; do out+=("$p"); done < <(find "$PRIVATE_ROOT" -maxdepth 2 \( -path '*/vuln-*/summary.txt' -o -path '*/schema-compat-*/receipt.json' \) -print 2>/dev/null)
  local p; for p in "${out[@]}"; do if [[ -e "$p" ]]; then printf '%s\n' "$p"; fi; done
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
  local names paths p
  names="$(jq -r '.containers[], .networks[]' "$MANIFEST")" || fail "manifest-incomplete"
  paths="$(jq -r '.mountpoints[], .work_dirs[], .audit_dirs[]' "$MANIFEST")" || fail "manifest-incomplete"
  for p in "${RELEASE_INPUTS[@]}"; do
    [[ "$p" == /* ]] || fail "release-input-not-absolute"
    [[ -e "$p" ]] || fail "release-input-missing"
  done
  while IFS= read -r p; do [[ -z "$p" ]] || validate_name "$p"; done <<<"$names"
  while IFS= read -r p; do
    [[ -n "$p" ]] || continue
    validate_path "$p" "$ROOT"
    PATHS+=("$VALID_PATH")
  done <<<"$paths"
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
  b6_ensure_private_dir "$out"
  [[ ! -e "$out/receipt.json" && ! -L "$out/receipt.json" ]] || fail "receipt-exists"
  resolve_protected
  validate_manifest
  announce
  local before_cache before_media
  local cache_dirs=("${!CACHE_DIRS[@]}") media_dirs=("${!MEDIA_DIRS[@]}")
  before_cache="$(inventory 2 "${cache_dirs[@]}")"
  before_media="$(inventory 1 "${media_dirs[@]}")"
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
    for p in "${PATHS[@]}"; do
      [[ -e "$p" ]] || continue
      validate_path "$p" "$ROOT"
      delete_path "$p" || exit 1
      DELETED_PATHS=$((DELETED_PATHS + 1))
    done
    [[ -z "$(docker ps -a --filter 'name=^b7-' --format '{{.Names}}')" ]] || fail "b7-container-remains"
    [[ -z "$(docker network ls --filter 'name=^b7-' --format '{{.Name}}')" ]] || fail "b7-network-remains"
  else
    DELETED_CONTAINERS=0; DELETED_NETWORKS=0; DELETED_PATHS=0
  fi
  local after_cache after_media
  after_cache="$(inventory 2 "${cache_dirs[@]}")"
  after_media="$(inventory 1 "${media_dirs[@]}")"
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
  # Nothing in here may reach a real container runtime or a network.
  mkdir "$tmp/bin"
  local tool; for tool in docker podman psql curl; do printf '#!/bin/sh\n' >"$tmp/bin/$tool"; chmod 700 "$tmp/bin/$tool"; done
  export PATH="$tmp/bin:$PATH"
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
  m="$tmp/m-empty.json"; jq -n --arg p "$root/b7-owned" '{run_id:"x",namespace:"n",containers:[],networks:[],mountpoints:[],work_dirs:[$p],audit_dirs:[],file_ids:[],release_inputs:[],readonly_media_root:"media"}' >"$m"; chmod 600 "$m"
  expect_fail empty_release release-inputs-required env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o5"
  m="$tmp/m-root.json"; mkmanifest "$m" "$root" "$rel"
  expect_fail private_root path-outside-private-root env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o7"
  m="$tmp/m-name.json"; mkmanifest "$m" "$root/b7-owned" "$rel"; jq '.containers=["teldrive"]' "$m" >"$m.new"; cat "$m.new" >"$m"
  expect_fail foreign_container name-not-owned env B7_VFS_CACHE="$tmp/cache" B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o8"
  # dry-run must not delete
  local owned="$root/b7-owned"; mkdir -p "$owned"; chmod 700 "$owned"; : >"$owned/keep"
  m="$tmp/m-owned.json"; mkmanifest "$m" "$owned" "$rel"
  B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" B7_VFS_CACHE="$tmp/cache" \
    "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o6" >/dev/null
  if [[ -e "$owned/keep" ]]; then echo "self-test: PASS dry-run-nondestructive"; else echo "self-test: FAIL dry-run deleted" >&2; ok=1; fi

  # Real deletions, with a docker that knows no container.
  check() {
    local manifest="$1" out="$2"; shift 2
    env B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_VFS_CACHE="$tmp/cache" B7_MEDIA_ROOT="$tmp/media" "$@" \
      "$SCRIPT_DIR/cleanup-check.sh" --manifest "$manifest" --execute --out "$out"
  }
  local dir case_ var want data protected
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
  # Links: LINK leads to b7-<case>/data, the cache or media root is the third column, the manifest names the fourth.
  local link
  while read -r case_ var link protected dir want; do
    mkdir -p "$root/b7-$case_/data" "$tmp/$case_/vfs"; echo unsent >"$root/b7-$case_/data/file"
    rmdir "$tmp/$case_/vfs"
    mkdir -p "$(dirname -- "$tmp/$link")"; ln -s "$root/b7-$case_/data" "$tmp/$link"
    m="$tmp/m-$case_.json"; mkmanifest "$m" "$root/$dir" "$rel"
    expect_fail "$case_" "$want" check "$m" "$tmp/o-$case_" "$var=$tmp/$protected"
    if [[ ! -s "$root/b7-$case_/data/file" ]]; then echo "self-test: FAIL $case_ deleted the file" >&2; ok=1; fi
  done <<'EOF_CASES'
link-cache B7_VFS_CACHE l1 l1 b7-link-cache cache-path-refused
link-media B7_MEDIA_ROOT l2 l2 b7-link-media media-path-refused
link-vfs B7_VFS_CACHE link-vfs/vfs link-vfs b7-link-vfs cache-path-refused
link-meta B7_VFS_CACHE link-meta/vfsMeta link-meta b7-link-meta cache-path-refused
link-remote B7_VFS_CACHE link-remote/vfs/remote link-remote b7-link-remote cache-path-refused
link-deep B7_VFS_CACHE link-deep/vfs/remote/a/b link-deep b7-link-deep cache-path-refused
EOF_CASES
  # A link behind a link, a link to one file, and links that stay in the cache or loop.
  dry_run() {
    env B7_PRIVATE_DIR="$root" B6_PRIVATE_DIR="$tmp/b6" B7_MEDIA_ROOT="$tmp/media" B7_VFS_CACHE="$2" \
      "$SCRIPT_DIR/cleanup-check.sh" --manifest "$1" --dry-run --out "$tmp/o-$3"
  }
  mkdir -p "$root/b7-chain/data" "$tmp/disk/sub" "$tmp/chain/vfs/r" "$tmp/one/vfs/r/s" "$tmp/loop/vfs/r/s"
  echo unsent >"$root/b7-chain/data/file"
  ln -s "$tmp/disk" "$tmp/chain/vfs/r/disk"; ln -s "$root/b7-chain/data" "$tmp/disk/sub/data"
  ln -s "$root/b7-chain/data/file" "$tmp/one/vfs/r/s/file"
  ln -s "$tmp/loop" "$tmp/loop/vfs/r/s/loop"
  m="$tmp/m-chain.json"; mkmanifest "$m" "$root/b7-chain" "$rel"
  expect_fail link_behind_link cache-path-refused dry_run "$m" "$tmp/chain" chain
  expect_fail link_to_file cache-path-refused dry_run "$m" "$tmp/one" one
  if dry_run "$m" "$tmp/loop" loop >/dev/null; then echo "self-test: PASS link inside the cache"; else echo "self-test: FAIL link inside the cache refused" >&2; ok=1; fi
  # The other direction: the manifest names a link to the cache.
  echo unsent >"$tmp/cache/file"
  ln -s "$tmp/cache" "$root/b7-to-cache"; mkdir "$root/backups"; echo dump >"$root/backups/a.sql"; ln -s "$root/backups" "$root/b7-to-backups"
  while read -r case_ dir want; do
    m="$tmp/m-$case_.json"; mkmanifest "$m" "$root/$dir" "$rel"
    expect_fail "$case_" "$want" check "$m" "$tmp/o-$case_"
  done <<'EOF_CASES'
to-cache b7-to-cache path-is-link
to-cache-slash b7-to-cache/ path-outside-private-root
to-backups-slash b7-to-backups/ path-not-owned
no-prefix backups path-not-owned
EOF_CASES
  if [[ ! -s "$tmp/cache/file" || ! -s "$root/backups/a.sql" ]]; then echo "self-test: FAIL a link lost its target" >&2; ok=1; fi
  mkdir "$tmp/broken"; ln -s "$tmp/gone" "$tmp/broken/vfs"
  expect_fail broken_link vfs-cache-unresolved check "$tmp/m-owned.json" "$tmp/o-broken" B7_VFS_CACHE="$tmp/broken"
  m="$tmp/m-norelease.json"; mkmanifest "$m" "$owned" "$tmp/gone"
  expect_fail missing_release release-input-missing check "$m" "$tmp/o-norelease"
  mkdir -m 700 "$root/b7-out"; m="$tmp/m-out.json"; mkmanifest "$m" "$root/b7-out" "$rel"
  expect_fail output_inside output-path-refused check "$m" "$root/b7-out/o"
  # Links that change after the check: docker rm runs between it and the deletion of the paths.
  mkdir -p "$root/b7-late/data" "$tmp/late"; echo unsent >"$root/b7-late/data/file"
  printf '#!/bin/sh\n[ "$1" != rm ] || ln -s "%s" "%s"\n' "$root/b7-late/data" "$tmp/late/vfs" >"$tmp/bin/docker"
  m="$tmp/m-late.json"; mkmanifest "$m" "$root/b7-late" "$rel"; jq '.containers=["b7-c"]' "$m" >"$m.new"; cat "$m.new" >"$m"
  expect_fail late_link cache-path-refused check "$m" "$tmp/o-late" B7_VFS_CACHE="$tmp/late"
  if [[ ! -s "$root/b7-late/data/file" ]]; then echo "self-test: FAIL late link deleted the file" >&2; ok=1; fi
  printf '#!/bin/sh\n' >"$tmp/bin/docker"
  mkdir -p "$tmp/moved/b7-m"; echo keep >"$tmp/moved/b7-m/file"; ln -s "$tmp/moved" "$root/b7-parent"
  if (delete_path "$root/b7-parent/b7-m") 2>/dev/null || [[ ! -s "$tmp/moved/b7-m/file" ]]; then echo "self-test: FAIL deleted through a changed parent" >&2; ok=1; else echo "self-test: PASS changed parent"; fi

  # Both modes name every directory and the dumps in it before anything is deleted.
  local seen dry; dir="$root/b7-dumps"; mkdir "$dir"
  echo x >"$dir/prod.sql"; printf -- '--\n-- PostgreSQL database cluster dump\n--\n' >"$dir/unnamed"; echo x >"$dir/other"
  m="$tmp/m-dumps.json"; mkmanifest "$m" "$dir" "$rel"
  dry="$(B7_PRIVATE_DIR="$root" B7_MEDIA_ROOT="$tmp/media" B7_VFS_CACHE="$tmp/cache" "$SCRIPT_DIR/cleanup-check.sh" --manifest "$m" --dry-run --out "$tmp/o-dumps-dry" | grep -v ' containers=')" || true
  seen="$(check "$m" "$tmp/o-dumps" | grep -v ' containers=')" || true
  if [[ "$dry" == "$seen" && "$seen" == *"path $dir bytes="* && "$seen" == *"dump $dir/prod.sql bytes=2"* && "$seen" == *"dump $dir/unnamed bytes="* && "$seen" != *"$dir/other"* && ! -e "$dir" ]]; then
    echo "self-test: PASS list"
  else
    echo "self-test: FAIL list: $dry / $seen" >&2; ok=1
  fi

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

  if [[ "$(mounts_below "/r/b7 a" /none <"$tmp/mounts" | tr '\0' '|')" == "/r/b7 a/films|" ]]; then echo "self-test: PASS mounts below"; else echo "self-test: FAIL mounts below" >&2; ok=1; fi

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
    [[ -d "$MEDIA_ROOT" ]] || fail "media-root-missing"
    for input in "${RELEASE_INPUTS[@]}"; do [[ -e "$input" ]] || fail "release-input-missing"; done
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
    ROOT="$(realpath -e -- "$PRIVATE_ROOT" 2>/dev/null)" || fail "private-root-missing"
    OUT="${OUT:-$PRIVATE_ROOT/cleanup-$(date -u +%Y%m%dT%H%M%SZ)}"
    if [[ "$MODE" == execute ]]; then run_cleanup true "$OUT"; else run_cleanup false "$OUT"; fi
    ;;
  *) usage ;;
esac
