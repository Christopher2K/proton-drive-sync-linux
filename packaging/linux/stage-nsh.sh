#!/usr/bin/env bash
# Stage the output of `nsh package --target linux` into the FHS install tree
# used by the release tarball and by packaging/nfpm.yaml.
#
# Both sync engines are staged during the Rust/Go coexistence window:
#
#   <app>/pds-engine      Rust engine (packaged default)
#   <app>/pds-engine-go   Go engine (one-release rollback via PDS_ENGINE_BIN)
#
# Usage:
#   packaging/linux/stage-nsh.sh \
#       --package <nsh-package-dir> \
#       --sidecar <sidecar-dir> \
#       --staging <staging-dir> \
#       --engine <pds-engine> \
#       --engine-go <pds-engine-go> \
#       [--version <version>]
#
# Both engines are required: the launcher defaults to Rust, so staging Go
# alone would produce a tree whose default engine is missing. The Go engine
# stays beside Rust for the one-release rollback window.
#
# The legacy positional form keeps the historical argument order and also
# requires the Rust engine through PDS_ENGINE_RUST_BIN:
#   PDS_ENGINE_RUST_BIN=<pds-engine> \
#     packaging/linux/stage-nsh.sh <nsh-package-dir> <pds-engine-go> \
#       <sidecar-dir> <staging-dir> [version]
# It is kept only so old call sites fail loudly instead of silently staging a
# Rust-default launcher with no Rust binary; new callers should use the named
# form above.
#
# <nsh-package-dir> is the directory nsh writes, named after the app
# (`Proton Drive Sync`), containing:
#
#   ProtonDriveSync
#   nsh/                       bundle + runtime assets
#   *.desktop, *.metainfo.xml  (nsh's minimal metadata; replaced here)
#
# The staged tree is:
#
#   staging/bin/proton-drive-sync
#   staging/lib/proton-drive-sync/
#     ProtonDriveSync
#     nsh/
#     pds-engine               Rust engine (default)
#     pds-engine-go            Go engine (rollback)
#     sidecar/                 with node_modules vendored
#   staging/share/applications/dev.christopher2k.protondrivesync.desktop
#   staging/share/metainfo/dev.christopher2k.protondrivesync.metainfo.xml
#   staging/share/icons/hicolor/scalable/apps/dev.christopher2k.protondrivesync.svg
#   staging/share/icons/hicolor/1024x1024/apps/dev.christopher2k.protondrivesync.png
#   staging/share/doc/proton-drive-sync/{LICENSE,README.md}
#
# The launcher, desktop entry, AppStream metadata and icon carry the real
# application id (dev.christopher2k.protondrivesync), replacing nsh's
# minimal generated metadata.
set -euo pipefail

fail() { echo "stage-nsh: $*" >&2; exit 1; }

usage() { # [exit-code]
  echo "usage: $0 --package <dir> --sidecar <dir> --staging <dir> \\" >&2
  echo "          --engine <bin> --engine-go <bin> [--version <version>]" >&2
  echo "   or: PDS_ENGINE_RUST_BIN=<bin> $0 <nsh-package-dir> <engine-go-bin> <sidecar-dir> <staging-dir> [version]" >&2
  exit "${1:-2}"
}

pkg_dir=""
engine_go=""
engine_rust=""
sidecar_dir=""
staging=""
version=""

if [ "$#" -gt 0 ] && [ "${1#--}" != "$1" ]; then
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --package) [ "$#" -ge 2 ] || usage; pkg_dir=$2; shift 2 ;;
      --sidecar) [ "$#" -ge 2 ] || usage; sidecar_dir=$2; shift 2 ;;
      --staging) [ "$#" -ge 2 ] || usage; staging=$2; shift 2 ;;
      --engine-go) [ "$#" -ge 2 ] || usage; engine_go=$2; shift 2 ;;
      --engine) [ "$#" -ge 2 ] || usage; engine_rust=$2; shift 2 ;;
      --version) [ "$#" -ge 2 ] || usage; version=$2; shift 2 ;;
      -h|--help) usage 0 ;;
      *) echo "stage-nsh: unknown argument: $1" >&2; usage ;;
    esac
  done
else
  # Legacy positional form; the Rust engine must come from the environment
  # because the launcher now defaults to it.
  [ "$#" -ge 4 ] && [ "$#" -le 5 ] || usage
  pkg_dir=$1
  engine_go=$2
  sidecar_dir=$3
  staging=$4
  if [ "$#" -eq 5 ]; then
    version=$5
  fi
  engine_rust=${PDS_ENGINE_RUST_BIN:-}
  [ -n "$engine_rust" ] \
    || fail "legacy positional form requires PDS_ENGINE_RUST_BIN=<pds-engine>; the packaged default is Rust and staging Go alone would produce a broken launcher"
fi

[ -n "$pkg_dir" ] || usage
[ -n "$engine_go" ] || usage
[ -n "$engine_rust" ] || usage
[ -n "$sidecar_dir" ] || usage
[ -n "$staging" ] || usage

repo_root="$(cd "$(dirname "$0")/../.." && pwd)"
if [ -z "$version" ]; then
  version="$(sed -n 's/.*"version": *"\([^"]*\)".*/\1/p' "$repo_root/sidecar/package.json" | head -n1)"
fi
[ -n "$version" ] || fail "could not determine the product version"

[ -x "$pkg_dir/ProtonDriveSync" ] || fail "missing NSH runner: $pkg_dir/ProtonDriveSync"
[ -d "$pkg_dir/nsh" ] || fail "missing NSH bundle directory: $pkg_dir/nsh"
[ -x "$engine_rust" ] || fail "missing Rust engine binary: $engine_rust"
[ -x "$engine_go" ] || fail "missing Go engine binary: $engine_go"
[ -f "$sidecar_dir/package.json" ] || fail "missing sidecar package: $sidecar_dir/package.json"

app_dir="$staging/lib/proton-drive-sync"

rm -rf "$staging"
mkdir -p \
  "$staging/bin" \
  "$app_dir" \
  "$staging/share/applications" \
  "$staging/share/metainfo" \
  "$staging/share/icons/hicolor/scalable/apps" \
  "$staging/share/icons/hicolor/1024x1024/apps" \
  "$staging/share/doc/proton-drive-sync"

# NSH runner + its sibling bundle.
install -m755 "$pkg_dir/ProtonDriveSync" "$app_dir/ProtonDriveSync"
cp -a "$pkg_dir/nsh" "$app_dir/nsh"

# Both engines are discovered as siblings of the runner. Rust is the
# packaged default; Go stays beside it for the one-release rollback selected
# with PDS_ENGINE_BIN.
install -m755 "$engine_rust" "$app_dir/pds-engine"
install -m755 "$engine_go" "$app_dir/pds-engine-go"
cp -a "$sidecar_dir" "$app_dir/sidecar"
# Local caches are never needed at runtime.
rm -rf "$app_dir/sidecar/.cache" "$app_dir/sidecar/node_modules/.cache"

# Launcher: resolves PREFIX from its own location, then execs the runner with
# the packaged engine/sidecar, launcher autostart path, Node/FUSE PATH and a
# compatible GTK renderer.
install -m755 "$repo_root/packaging/linux/launcher.sh" \
  "$staging/bin/proton-drive-sync"

# Desktop entry, AppStream metadata and icons, all under the real app id.
install -m644 "$repo_root/packaging/linux/dev.christopher2k.protondrivesync.desktop" \
  "$staging/share/applications/dev.christopher2k.protondrivesync.desktop"
release_date="${PDS_RELEASE_DATE:-$(date -u +%F)}"
sed -e "s/@VERSION@/$version/g" \
  -e "s/@RELEASE_DATE@/$release_date/g" \
  "$repo_root/packaging/linux/dev.christopher2k.protondrivesync.metainfo.xml" \
  > "$staging/share/metainfo/dev.christopher2k.protondrivesync.metainfo.xml"
install -m644 "$repo_root/packaging/linux/dev.christopher2k.protondrivesync.svg" \
  "$staging/share/icons/hicolor/scalable/apps/dev.christopher2k.protondrivesync.svg"

# nsh embeds the app icon in the bundle; install the same 1024x1024 PNG for
# the desktop icon theme. Fall back to the app source when a future nsh
# version changes the bundle layout.
icon_png="$pkg_dir/nsh/assets/app/assets/icon.png"
if [ ! -f "$icon_png" ]; then
  icon_png="$repo_root/app/assets/icon.png"
fi
[ -f "$icon_png" ] || fail "could not find the 1024x1024 app icon"
install -m644 "$icon_png" \
  "$staging/share/icons/hicolor/1024x1024/apps/dev.christopher2k.protondrivesync.png"

# Licenses and the user-facing readme travel with the binary tree.
install -m644 "$repo_root/LICENSE" "$staging/share/doc/proton-drive-sync/LICENSE"
install -m644 "$repo_root/README.md" "$staging/share/doc/proton-drive-sync/README.md"

echo "stage-nsh: staged $version into $staging"
