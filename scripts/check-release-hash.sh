#!/usr/bin/env bash
# Verify that nix/release.nix matches the published archive for the current
# product version, or pin that archive's hash with --pin.
#
# Without options, an unpublished archive (HTTP 404) is skipped so release PRs
# can pass CI before tag-release.yml publishes their artifacts. --require turns
# that 404 into an error for scripts/release.sh, which must never stack a new
# release on top of an unverified Nix pin.
set -euo pipefail

cd "$(dirname "$0")/.."

fail() { echo "check-release-hash: $*" >&2; exit 1; }

require=false
pin=false
case "${1:-}" in
  "") ;;
  --require) require=true ;;
  --pin) require=true; pin=true ;;
  *) echo "usage: scripts/check-release-hash.sh [--require|--pin]" >&2; exit 2 ;;
esac
[ "$#" -le 1 ] || { echo "usage: scripts/check-release-hash.sh [--require|--pin]" >&2; exit 2; }

version="$(sed -n 's/.*"version": *"\([^"]*\)".*/\1/p' sidecar/package.json | head -n1)"
[ -n "$version" ] || fail "could not read version from sidecar/package.json"

archive="proton-drive-sync-${version}-amd64.tar.xz"
url="https://github.com/Christopher2K/proton-drive-sync-linux/releases/download/v${version}/${archive}"
expected="$(sed -n 's/^  releaseHash = "\([^"]*\)";/\1/p' nix/release.nix | head -n1)"
[ -n "$expected" ] || fail "could not read releaseHash from nix/release.nix"

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT
archive_path="$tmpdir/$archive"
if ! http_code="$(curl -sSL --retry 3 -o "$archive_path" -w '%{http_code}' "$url")"; then
  fail "could not download $url"
fi

case "$http_code" in
  200) ;;
  404)
    if [ "$require" = true ]; then
      fail "$url is not published"
    fi
    echo "check-release-hash: v$version is not published yet; skipping"
    exit 0
    ;;
  *) fail "downloading $url returned HTTP $http_code" ;;
esac

actual="$(python3 - "$archive_path" <<'PY'
import base64
import hashlib
import sys

with open(sys.argv[1], "rb") as handle:
    digest = hashlib.sha256(handle.read()).digest()
print("sha256-" + base64.b64encode(digest).decode("ascii"))
PY
)"

if [ "$pin" = true ]; then
  if [ "$expected" = "$actual" ]; then
    echo "check-release-hash: v$version pin is already $actual"
    exit 0
  fi
  python3 - "$actual" <<'PY'
import re
import sys

path = "nix/release.nix"
with open(path, encoding="utf-8") as handle:
    text = handle.read()
updated, count = re.subn(
    r'(?m)^(  releaseHash = ")[^"]*(";)$',
    lambda match: match.group(1) + sys.argv[1] + match.group(2),
    text,
)
if count != 1:
    raise SystemExit(f"check-release-hash: expected one releaseHash, found {count}")
with open(path, "w", encoding="utf-8") as handle:
    handle.write(updated)
PY
  echo "check-release-hash: pinned v$version to $actual"
elif [ "$expected" != "$actual" ]; then
  fail "v$version hash mismatch: nix/release.nix has $expected, published archive is $actual"
else
  echo "check-release-hash: v$version matches $actual"
fi
