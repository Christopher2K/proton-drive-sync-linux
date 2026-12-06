#!/usr/bin/env bash
# Validate a staged NSH install tree without opening a window.
#
# Used by CI and the release workflow after packaging/linux/stage-nsh.sh.
# Verifies the self-contained app tree, metadata ids, licenses, executable
# bits, the launcher syntax, the engine flag parser, ELF portability, and
# (when available) desktop/AppStream validation and shared-library resolution.
#
# The release engine must be static and must not carry a Nix-store interpreter
# or shared dependencies (see packaging/linux/check-portable-elf.sh). A
# staging tree produced intentionally from Nix-store packages can opt out with
# PDS_ALLOW_NIX_STORE=1.
set -euo pipefail

fail() { echo "check-staging: $*" >&2; exit 1; }

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
  echo "usage: $0 <staging-dir> [version]" >&2
  exit 2
fi

staging=$1
version=${2:-}

repo_root="$(cd "$(dirname "$0")/../.." && pwd)"
app_dir="$staging/lib/proton-drive-sync"
launcher="$staging/bin/proton-drive-sync"
engine_rust="$app_dir/pds-engine"
desktop="$staging/share/applications/dev.christopher2k.protondrivesync.desktop"
metainfo="$staging/share/metainfo/dev.christopher2k.protondrivesync.metainfo.xml"
icon_svg="$staging/share/icons/hicolor/scalable/apps/dev.christopher2k.protondrivesync.svg"
icon_png="$staging/share/icons/hicolor/1024x1024/apps/dev.christopher2k.protondrivesync.png"
license="$staging/share/doc/proton-drive-sync/LICENSE"

[ -x "$launcher" ] || fail "missing launcher: $launcher"
[ -x "$app_dir/ProtonDriveSync" ] || fail "missing NSH runner: $app_dir/ProtonDriveSync"
[ -d "$app_dir/nsh" ] || fail "missing NSH bundle: $app_dir/nsh"
[ -f "$app_dir/nsh/bundle.nshc" ] || fail "missing NSH bytecode: $app_dir/nsh/bundle.nshc"
[ -f "$app_dir/nsh/app.json" ] || fail "missing NSH manifest: $app_dir/nsh/app.json"
[ -x "$engine_rust" ] || fail "missing Rust engine: $engine_rust"
[ -f "$app_dir/sidecar/src/index.ts" ] || fail "missing sidecar entry: $app_dir/sidecar/src/index.ts"
[ -d "$app_dir/sidecar/node_modules" ] || fail "sidecar dependencies are not vendored"
[ -f "$desktop" ] || fail "missing desktop entry: $desktop"
[ -f "$metainfo" ] || fail "missing AppStream metadata: $metainfo"
[ -f "$icon_svg" ] || fail "missing SVG icon: $icon_svg"
[ -f "$icon_png" ] || fail "missing PNG icon: $icon_png"
[ -f "$license" ] || fail "missing license: $license"

# The launcher must be valid POSIX shell and must not embed a build path.
sh -n "$launcher"
if grep -q "Developer/proton-drive-sync" "$launcher"; then
  fail "launcher contains a development path"
fi

# The packaged engine is Rust; PDS_ENGINE_BIN stays an optional custom-Rust
# override.
grep -qF "PDS_ENGINE_BIN:=\$app_dir/pds-engine}" "$launcher" \
  || fail "launcher does not default PDS_ENGINE_BIN to the Rust pds-engine"

# Metadata must use the real application id, and agree on the executable.
grep -q '^Exec=proton-drive-sync$' "$desktop" \
  || fail "desktop Exec= must be the launcher"
grep -q '^Icon=dev.christopher2k.protondrivesync$' "$desktop" \
  || fail "desktop Icon= must match the application id"
grep -q '<id>dev.christopher2k.protondrivesync</id>' "$metainfo" \
  || fail "AppStream id does not match the application id"
grep -q '<binary>proton-drive-sync</binary>' "$metainfo" \
  || fail "AppStream metadata does not list the launcher binary"
grep -q '"id":"dev.christopher2k.protondrivesync"' "$app_dir/nsh/app.json" \
  || fail "NSH manifest id does not match the application id"

if [ -n "$version" ]; then
  grep -q "<release version=\"$version\" date=" "$metainfo" \
    || fail "AppStream metadata does not carry dated release $version"
fi

# The engine's flag parser must answer --help.
[ -x "$engine_rust" ] || fail "Rust engine is not executable: $engine_rust"
"$engine_rust" --help >/dev/null 2>&1 \
  || fail "Rust engine --help failed: $engine_rust"

# Release artifacts must run on a clean machine: no Nix-store interpreter or
# shared dependency. The engine must be statically linked; the NSH runner
# stays dynamically linked against the distro GTK/WebKit stack, but its
# interpreter and NEEDED entries must still be portable. Intentional
# Nix-store staging trees opt out with PDS_ALLOW_NIX_STORE=1.
portable="$repo_root/packaging/linux/check-portable-elf.sh"
[ -x "$portable" ] || fail "missing portability checker: $portable"
if [ "${PDS_ALLOW_NIX_STORE:-0}" = "1" ]; then
  "$portable" --allow-nix-store "$app_dir/ProtonDriveSync"
  "$portable" --allow-nix-store "$engine_rust"
else
  "$portable" "$app_dir/ProtonDriveSync"
  "$portable" --require-static "$engine_rust"
fi

# Every non-system dependency must resolve on this machine.
if command -v ldd >/dev/null 2>&1; then
  for binary in "$app_dir/ProtonDriveSync" "$engine_rust"; do
    if ldd "$binary" 2>/dev/null | grep -q 'not found'; then
      echo "check-staging: unresolved libraries for $binary:" >&2
      ldd "$binary" | grep 'not found' >&2 || true
      exit 1
    fi
  done
fi

if command -v desktop-file-validate >/dev/null 2>&1; then
  desktop-file-validate "$desktop"
fi
if command -v appstreamcli >/dev/null 2>&1; then
  appstreamcli validate --no-net "$metainfo"
fi

echo "check-staging: staged NSH tree is valid"
