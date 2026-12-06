#!/usr/bin/env bash
# Check that a staged ELF binary is portable across Linux x86_64 machines.
#
# Release artifacts must never carry a Nix-store ELF interpreter or shared
# library dependency: those paths only exist on the machine that built the
# package. The release/staging path builds the Rust engine against musl and
# requires it to be statically linked, so the same binary runs on Ubuntu,
# Debian, Fedora, and NixOS without a Nix installation.
#
# Intentional Nix-store package builds (for example a `nix build` staging tree
# that links the Nix GTK/WebKit runtime) are still valid: pass
# `--allow-nix-store` or set PDS_ALLOW_NIX_STORE=1 to skip the portability
# rejection. That mode only checks that each path is an ELF executable.
#
# Usage:
#   packaging/linux/check-portable-elf.sh [--allow-nix-store] \
#       [--require-static] <binary> [binary ...]
set -euo pipefail

fail() { echo "check-portable-elf: $*" >&2; exit 1; }

allow_nix_store=${PDS_ALLOW_NIX_STORE:-0}
require_static=0
binaries=()

for argument in "$@"; do
  case "$argument" in
    --allow-nix-store) allow_nix_store=1 ;;
    --require-static) require_static=1 ;;
    -h|--help)
      sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    -*)
      echo "check-portable-elf: unknown option: $argument" >&2
      exit 2
      ;;
    *) binaries+=("$argument") ;;
  esac
done

if [ "${#binaries[@]}" -eq 0 ]; then
  echo "usage: $0 [--allow-nix-store] [--require-static] <binary> [binary ...]" >&2
  exit 2
fi

command -v readelf >/dev/null 2>&1 \
  || fail "readelf is required to inspect ELF interpreters and dependencies"

is_elf() { # <path>
  # 7f 45 4c 46 == \x7fELF
  [ "$(od -An -tx1 -N4 "$1" | tr -d ' \n')" = "7f454c46" ]
}

is_nix_store_path() { # <path>
  case "$1" in
    /nix/store/*) return 0 ;;
    *) return 1 ;;
  esac
}

check_binary() { # <path>
  binary=$1
  [ -f "$binary" ] || fail "binary not found: $binary"
  is_elf "$binary" || fail "not an ELF binary: $binary"

  interpreter="$(
    readelf -lW "$binary" 2>/dev/null \
      | sed -n 's/.*Requesting program interpreter: \(.*\)]/\1/p' \
      | head -n1
  )"
  needed="$(
    readelf -dW "$binary" 2>/dev/null \
      | sed -n 's/.*(NEEDED).*\[\(.*\)\]/\1/p' \
      || true
  )"
  runpath="$(
    readelf -dW "$binary" 2>/dev/null \
      | sed -n 's/.*(\(RPATH\|RUNPATH\)).*\[\(.*\)\]/\2/p' \
      || true
  )"

  if [ "$allow_nix_store" = "1" ]; then
    echo "check-portable-elf: $binary is ELF (Nix-store checks allowed)"
    return 0
  fi

  if [ -n "$interpreter" ]; then
    if is_nix_store_path "$interpreter"; then
      fail "$binary has a nonportable Nix-store interpreter: $interpreter"
    fi
    case "$interpreter" in
      /lib/*|/lib64/*|/usr/lib/*) ;;
      *)
        fail "$binary has a nonportable ELF interpreter: $interpreter"
        ;;
    esac
  fi

  while IFS= read -r dependency; do
    [ -n "$dependency" ] || continue
    if is_nix_store_path "$dependency" || [ "${dependency#/}" != "$dependency" ]; then
      fail "$binary depends on a nonportable shared library: $dependency"
    fi
  done <<<"$needed"

  if [ -n "$runpath" ] && grep -q '/nix/store/' <<<"$runpath"; then
    fail "$binary has a nonportable Nix-store RUNPATH: $runpath"
  fi

  if [ "$require_static" = "1" ]; then
    [ -z "$interpreter" ] \
      || fail "$binary is dynamically linked (interpreter: $interpreter); release engines must be static"
    [ -z "$needed" ] \
      || fail "$binary has dynamic dependencies; release engines must be static"
    echo "check-portable-elf: $binary is statically linked"
  else
    echo "check-portable-elf: $binary has no Nix-store interpreter or dependencies"
  fi
}

for binary in "${binaries[@]}"; do
  check_binary "$binary"
done

echo "check-portable-elf: portable ELF check passed"
