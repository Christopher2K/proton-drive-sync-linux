#!/usr/bin/env bash
# Validate a staged NSH install tree without opening a window.
#
# Used by CI and the release workflow after packaging/linux/stage-nsh.sh.
# Verifies the self-contained app tree, metadata ids, licenses, executable
# bits, the launcher syntax, the engine flag parser, and (when available)
# desktop/AppStream validation and shared-library resolution.
set -euo pipefail

fail() { echo "check-staging: $*" >&2; exit 1; }

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
  echo "usage: $0 <staging-dir> [version]" >&2
  exit 2
fi

staging=$1
version=${2:-}

app_dir="$staging/lib/proton-drive-sync"
launcher="$staging/bin/proton-drive-sync"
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
[ -x "$app_dir/pds-engine-go" ] || fail "missing engine: $app_dir/pds-engine-go"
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
  grep -q "<release version=\"$version\"/>" "$metainfo" \
    || fail "AppStream metadata does not carry version $version"
fi

# The Go engine's flag parser must answer --help (Go exits 0 for -help; the
# UI runner is not run because it opens a window).
"$app_dir/pds-engine-go" --help >/dev/null 2>&1

# Every non-system dependency must resolve on this machine.
if command -v ldd >/dev/null 2>&1; then
  for binary in "$app_dir/ProtonDriveSync" "$app_dir/pds-engine-go"; do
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
