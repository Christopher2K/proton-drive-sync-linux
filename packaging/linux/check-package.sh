#!/usr/bin/env bash
# Verify built release archives carry both sync engines.
#
# During the Rust/Go coexistence window every .deb, .rpm, and tarball must
# include `pds-engine` (the packaged default) and `pds-engine-go` (the
# one-release rollback) inside the self-contained /usr/lib/proton-drive-sync
# tree.
#
# Usage: packaging/linux/check-package.sh <archive> [archive ...]
set -euo pipefail

fail() { echo "check-package: $*" >&2; exit 1; }

if [ "$#" -lt 1 ]; then
  echo "usage: $0 <archive> [archive ...]" >&2
  exit 2
fi

check_listing() { # <archive> <listing>
  archive=$1
  listing=$2
  # A here-string avoids `pipefail` treating grep's early exit as a
  # SIGPIPE failure on large package listings.
  grep -qE '(^|/)pds-engine$' <<<"$listing" \
    || fail "$archive is missing pds-engine"
  grep -qE '(^|/)pds-engine-go$' <<<"$listing" \
    || fail "$archive is missing pds-engine-go"
  grep -qE '(^|/)bin/proton-drive-sync$' <<<"$listing" \
    || fail "$archive is missing the proton-drive-sync launcher"
}

for archive in "$@"; do
  [ -f "$archive" ] || fail "archive not found: $archive"
  case "$archive" in
    *.deb)
      command -v dpkg-deb >/dev/null 2>&1 \
        || fail "dpkg-deb is required to inspect $archive"
      listing="$(dpkg-deb -c "$archive")"
      ;;
    *.rpm)
      command -v rpm >/dev/null 2>&1 \
        || fail "rpm is required to inspect $archive"
      listing="$(rpm -qpl "$archive")"
      ;;
    *.tar|*.tar.gz|*.tar.xz|*.tgz)
      listing="$(tar -tf "$archive")"
      ;;
    *)
      fail "unsupported package type: $archive"
      ;;
  esac
  check_listing "$archive" "$listing"
done

echo "check-package: all archives carry pds-engine, pds-engine-go, and the launcher"
