#!/usr/bin/env bash
# Build the portable x86_64 Linux `pds-engine` used in release/staging trees.
#
# The Nix development shell builds GNU binaries linked against the Nix store
# (interpreter + libgcc/libc). Those binaries are correct for `devenv` tests
# and NixOS packages, but they cannot execute on a clean Ubuntu/Debian system
# after `dpkg -i`. The release engine therefore targets musl and is statically
# linked:
#
#   cargo build --locked --release --target x86_64-unknown-linux-musl
#
# Ubuntu CI uses rustup's musl standard library plus musl-tools' `musl-gcc`.
# A local Nix checkout without rustup builds the same crate/Cargo.lock through
# `nix build .#pds-engine-musl` (pkgsCross.musl64), so no Rust toolchain
# download is needed in the devenv.
#
# The result is checked for a nonportable interpreter or shared dependencies
# before it is reported successful. This script changes only build inputs; the
# engine's defaults and CLI are untouched.
#
# Usage:
#   scripts/build-engine-rs-musl.sh [--output <path>]
#
# Environment:
#   PDS_MUSL_CC   C compiler to use instead of auto-detection
#                 (`musl-gcc` on Ubuntu, or
#                 `x86_64-unknown-linux-musl-gcc` from pkgsCross.musl64).
#   PDS_MUSL_NIX  set to 1 to force the Nix cross build.
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$repo_root"

target=x86_64-unknown-linux-musl
binary=engine-rs/target/$target/release/pds-engine
output=""

usage() {
  echo "usage: $0 [--output <path>]" >&2
  exit 2
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --output)
      [ "$#" -ge 2 ] || usage
      output=$2
      shift 2
      ;;
    -h|--help)
      sed -n '2,33p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "build-engine-rs-musl: unknown argument: $1" >&2
      usage
      ;;
  esac
done

if [ -z "$output" ]; then
  output=$binary
fi

fail() { echo "build-engine-rs-musl: $*" >&2; exit 1; }

# --- pick a toolchain path ---------------------------------------------------
nix_build_musl() {
  command -v nix >/dev/null 2>&1 || return 1
  local store
  store="$(
    nix build --no-link --print-out-paths .#pds-engine-musl 2>/dev/null \
      | tail -n1
  )" || return 1
  [ -n "$store" ] && [ -x "$store/bin/pds-engine" ] || return 1
  install -Dm755 "$store/bin/pds-engine" "$output"
}

resolve_musl_cc() {
  if [ -n "${PDS_MUSL_CC:-}" ]; then
    printf '%s\n' "$PDS_MUSL_CC"
    return 0
  fi
  if command -v musl-gcc >/dev/null 2>&1; then
    command -v musl-gcc
    return 0
  fi
  if command -v x86_64-unknown-linux-musl-gcc >/dev/null 2>&1; then
    command -v x86_64-unknown-linux-musl-gcc
    return 0
  fi
  if command -v nix >/dev/null 2>&1; then
    local store
    store="$(
      nix build --no-link --print-out-paths .#musl-toolchain 2>/dev/null \
        | tail -n1
    )" || return 1
    if [ -n "$store" ] && [ -x "$store/bin/x86_64-unknown-linux-musl-gcc" ]; then
      printf '%s\n' "$store/bin/x86_64-unknown-linux-musl-gcc"
      return 0
    fi
  fi
  return 1
}

rust_target_installed() {
  local libdir
  libdir="$(rustc --print target-libdir --target "$target" 2>/dev/null)" \
    || return 1
  [ -d "$libdir" ] || return 1
  compgen -G "$libdir/libstd-*" >/dev/null
}

build_with_nix=0
if [ "${PDS_MUSL_NIX:-0}" = "1" ]; then
  build_with_nix=1
elif ! command -v rustc >/dev/null 2>&1 || ! command -v cargo >/dev/null 2>&1; then
  build_with_nix=1
elif command -v rustup >/dev/null 2>&1 && ! rust_target_installed; then
  # CI (and a normal rustup install) gets the musl standard library from
  # rustup. On a Nix-only machine rustup is absent, so use the pinned Nix
  # cross build instead of downloading a toolchain.
  if ! rustup target add "$target"; then
    echo "build-engine-rs-musl: rustup cannot add $target; trying the Nix cross build" >&2
    build_with_nix=1
  fi
elif ! rust_target_installed; then
  if command -v nix >/dev/null 2>&1; then
    build_with_nix=1
  else
    fail "Rust target $target is not installed; run 'rustup target add $target'"
  fi
fi

if [ "$build_with_nix" = "1" ]; then
  command -v nix >/dev/null 2>&1 \
    || fail "neither a musl Rust target nor Nix is available"
  echo "build-engine-rs-musl: building $target through nix .#pds-engine-musl"
  nix_build_musl \
    || fail "nix build .#pds-engine-musl failed (is the flake tracked in git?)"
else
  musl_cc="$(resolve_musl_cc)" \
    || fail "no musl C compiler found. Install musl-tools (Ubuntu) \
or set PDS_MUSL_CC to x86_64-unknown-linux-musl-gcc from pkgsCross.musl64.stdenv.cc"

  # The linker and the `cc` crate (bundled SQLite) must both use the musl
  # cross compiler. Prefer target-suffixed variables so any host-side build
  # script still uses the host compiler.
  musl_prefix="${musl_cc%gcc}"
  musl_cxx=""
  musl_ar=""
  if [ "$musl_prefix" != "$musl_cc" ] && [ -x "${musl_prefix}g++" ]; then
    musl_cxx="${musl_prefix}g++"
  fi
  if [ "$musl_prefix" != "$musl_cc" ] && [ -x "${musl_prefix}ar" ]; then
    musl_ar="${musl_prefix}ar"
  elif command -v ar >/dev/null 2>&1; then
    musl_ar="$(command -v ar)"
  fi

  export CC_x86_64_unknown_linux_musl="$musl_cc"
  export CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER="$musl_cc"
  [ -z "$musl_cxx" ] || export CXX_x86_64_unknown_linux_musl="$musl_cxx"
  [ -z "$musl_ar" ] || export AR_x86_64_unknown_linux_musl="$musl_ar"

  echo "build-engine-rs-musl: building $target with $musl_cc"
  cargo build \
    --locked \
    --release \
    --target "$target" \
    --manifest-path engine-rs/Cargo.toml \
    --bin pds-engine

  if [ "$output" != "$binary" ]; then
    install -Dm755 "$binary" "$output"
  fi
fi

chmod 755 "$output"

# --- reject nonportable ELF outputs -----------------------------------------
"$repo_root/packaging/linux/check-portable-elf.sh" --require-static "$output"
"$output" --help >/dev/null 2>&1 \
  || fail "the built engine cannot answer --help: $output"

sha256="$(sha256sum "$output" | cut -d' ' -f1)"
echo "build-engine-rs-musl: $output"
echo "build-engine-rs-musl: sha256 $sha256"
