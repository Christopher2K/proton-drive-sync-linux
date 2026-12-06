#!/usr/bin/env bash
# Install the NSH desktop shell plus the Rust sync engine and vendored Node
# sidecar.
#
# Layout (PREFIX defaults to /usr/local):
#   $PREFIX/bin/proton-drive-sync                        launcher
#   $PREFIX/lib/proton-drive-sync/ProtonDriveSync        NSH release runner
#   $PREFIX/lib/proton-drive-sync/nsh/                   bundled UI
#   $PREFIX/lib/proton-drive-sync/pds-engine             Rust sync engine
#   $PREFIX/lib/proton-drive-sync/sidecar/               Node sidecar (deps vendored)
#   $PREFIX/share/applications/dev.christopher2k.protondrivesync.desktop
#   $PREFIX/share/metainfo/dev.christopher2k.protondrivesync.metainfo.xml
#   $PREFIX/share/icons/hicolor/.../dev.christopher2k.protondrivesync.{svg,png}
#   $PREFIX/share/doc/proton-drive-sync/{LICENSE,README.md}
#
# Works from an extracted release tarball (bin/, lib/, share/ at the tar root)
# or from a repository checkout after `nsh package --target linux` has written
# `.nsh/out/Proton Drive Sync` and the portable engine is built
# at `engine-rs/target/x86_64-unknown-linux-musl/release/pds-engine` (built by
# `scripts/build-engine-rs-musl.sh`). An existing GNU `target/release` build is
# accepted as a fallback, but it only runs where its build toolchain exists.
#
# Usage:
#   sudo packaging/linux/install.sh
#   PREFIX=$HOME/.local packaging/linux/install.sh
#
# Environment:
#   PDS_APP_PACKAGE  override the repository `.nsh/out` package directory
#   PDS_ENGINE_RUST_BIN override the built Rust engine binary
#   PDS_SKIP_SIDECAR_DEPS=1  do not run npm ci when dependencies are absent
#
# `PDS_ENGINE_BIN` is a runtime override, not an install input, and may point
# at a custom Rust engine build.
#
# This script never creates or edits an XDG autostart entry. The application
# only writes one when the user enables "Start at login".
set -euo pipefail

script_dir="$(cd "$(dirname "$0")" && pwd)"

fail() { echo "install.sh: $*" >&2; exit 1; }

# --- locate a staged tree ----------------------------------------------------
SOURCE=""
TEMP_TREE=""
cleanup() {
  if [ -n "$TEMP_TREE" ]; then
    rm -rf "$TEMP_TREE"
  fi
}
trap cleanup EXIT

if [ -x "$script_dir/bin/proton-drive-sync" ] \
  && [ -d "$script_dir/lib/proton-drive-sync" ]; then
  # Extracted release tarball.
  SOURCE=$script_dir
elif [ -f "$script_dir/stage-nsh.sh" ]; then
  # Repository checkout. Build/stage into a temporary tree with the same
  # layout as the release tarball.
  repo="$(cd "$script_dir/../.." && pwd)"
  package_dir="${PDS_APP_PACKAGE:-$repo/.nsh/out/Proton Drive Sync}"
  if [ -n "${PDS_ENGINE_RUST_BIN:-}" ]; then
    engine_rust_bin=$PDS_ENGINE_RUST_BIN
  elif [ -x "$repo/engine-rs/target/x86_64-unknown-linux-musl/release/pds-engine" ]; then
    engine_rust_bin="$repo/engine-rs/target/x86_64-unknown-linux-musl/release/pds-engine"
  else
    engine_rust_bin="$repo/engine-rs/target/release/pds-engine"
  fi
  sidecar_dir="$repo/sidecar"

  [ -x "$package_dir/ProtonDriveSync" ] \
    || fail "NSH package not found at '$package_dir' — run 'nsh package --target linux .' first"
  [ -x "$engine_rust_bin" ] \
    || fail "Rust engine binary not found at '$engine_rust_bin' — run 'scripts/build-engine-rs-musl.sh' (portable release build)"
  [ -f "$sidecar_dir/package.json" ] || fail "sidecar not found at '$sidecar_dir'"

  TEMP_TREE="$(mktemp -d)"
  "$script_dir/stage-nsh.sh" \
    --package "$package_dir" \
    --sidecar "$sidecar_dir" \
    --staging "$TEMP_TREE/tree" \
    --engine "$engine_rust_bin"
  SOURCE="$TEMP_TREE/tree"
else
  fail "no staged install tree next to this script and no repository checkout found"
fi

PREFIX="${PREFIX:-/usr/local}"
APP_DIR="$PREFIX/lib/proton-drive-sync"

if [ "$(id -u)" -eq 0 ]; then
  SUDO=""
else
  SUDO="$(command -v sudo || true)"
  [ -n "$SUDO" ] \
    || fail "not root and sudo is unavailable; run as root or set PREFIX to a writable directory"
fi

echo "==> Installing launcher to $PREFIX/bin"
$SUDO install -Dm755 "$SOURCE/bin/proton-drive-sync" \
  "$PREFIX/bin/proton-drive-sync"

echo "==> Installing the NSH app tree to $APP_DIR"
$SUDO mkdir -p "$PREFIX/lib"
$SUDO rm -rf "$APP_DIR"
$SUDO cp -a "$SOURCE/lib/proton-drive-sync" "$APP_DIR"
$SUDO chmod 755 "$APP_DIR/ProtonDriveSync" "$APP_DIR/pds-engine"

echo "==> Installing desktop entry, AppStream metadata, and icons"
$SUDO install -Dm644 \
  "$SOURCE/share/applications/dev.christopher2k.protondrivesync.desktop" \
  "$PREFIX/share/applications/dev.christopher2k.protondrivesync.desktop"
$SUDO install -Dm644 \
  "$SOURCE/share/metainfo/dev.christopher2k.protondrivesync.metainfo.xml" \
  "$PREFIX/share/metainfo/dev.christopher2k.protondrivesync.metainfo.xml"
$SUDO install -Dm644 \
  "$SOURCE/share/icons/hicolor/scalable/apps/dev.christopher2k.protondrivesync.svg" \
  "$PREFIX/share/icons/hicolor/scalable/apps/dev.christopher2k.protondrivesync.svg"
$SUDO install -Dm644 \
  "$SOURCE/share/icons/hicolor/1024x1024/apps/dev.christopher2k.protondrivesync.png" \
  "$PREFIX/share/icons/hicolor/1024x1024/apps/dev.christopher2k.protondrivesync.png"
$SUDO install -Dm644 "$SOURCE/share/doc/proton-drive-sync/LICENSE" \
  "$PREFIX/share/doc/proton-drive-sync/LICENSE"
$SUDO install -Dm644 "$SOURCE/share/doc/proton-drive-sync/README.md" \
  "$PREFIX/share/doc/proton-drive-sync/README.md"

if [ -d "$APP_DIR/sidecar/node_modules" ]; then
  echo "==> Sidecar dependencies already vendored"
elif [ "${PDS_SKIP_SIDECAR_DEPS:-}" = "1" ]; then
  echo "==> Skipping sidecar deps (PDS_SKIP_SIDECAR_DEPS=1)"
  echo "    Run 'npm ci' in $APP_DIR/sidecar before first use."
else
  echo "==> Vendoring sidecar dependencies (npm ci; Node >= 20 required)"
  ( cd "$APP_DIR/sidecar" && $SUDO env HOME="$HOME" npm ci --no-audit --no-fund )
fi

echo "==> Done. Launch 'Proton Drive Sync' from your application menu,"
echo "    or run 'proton-drive-sync' from a terminal."
