#!/bin/sh
# Launcher for the packaged NSH desktop shell.
#
# The NSH package output (runner + nsh/) lives in
# `$PREFIX/lib/proton-drive-sync`, together with both sync engines and the
# vendored Node sidecar. That directory is deliberately outside the runner
# binary so the package is a self-contained app tree:
#
#   /usr/lib/proton-drive-sync/
#     ProtonDriveSync     NSH release runner
#     nsh/                bundled JS/bytecode and app assets
#     pds-engine          Rust sync engine (packaged default)
#     pds-engine-go       Go sync engine (one-release rollback)
#     sidecar/            Node + Proton SDK (sibling discovery)
#
# This wrapper exists so packaging can set the environment the app needs
# without relying on a login shell:
#
#   * PDS_ENGINE_BIN / PDS_SIDECAR_DIR point at the packaged siblings; Rust
#     is the default, and a caller can roll back to Go by overriding
#     PDS_ENGINE_BIN with $app_dir/pds-engine-go;
#   * PDS_AUTOSTART_EXE makes the XDG autostart entry launch this wrapper
#     (with --minimized), not the bare NSH runner;
#   * PATH keeps the system Node/npm and fusermount3 visible to the engine;
#   * GSK_RENDERER=cairo is the broadly compatible GTK4 renderer.
#
# Every value is only a default: a caller can override any of them.
set -eu

self=$0
if command -v readlink >/dev/null 2>&1; then
  resolved=$(readlink -f "$self" 2>/dev/null || true)
  if [ -n "$resolved" ]; then
    self=$resolved
  fi
fi

prefix=$(CDPATH='' cd -- "$(dirname "$self")/.." && pwd)
app_dir=${PDS_APP_DIR:-"$prefix/lib/proton-drive-sync"}
PDS_APP_DIR=$app_dir
export PDS_APP_DIR

: "${PDS_ENGINE_BIN:=$app_dir/pds-engine}"
export PDS_ENGINE_BIN
: "${PDS_SIDECAR_DIR:=$app_dir/sidecar}"
export PDS_SIDECAR_DIR

# Preserve an explicit override; otherwise point autostart at this wrapper.
if [ -z "${PDS_AUTOSTART_EXE:-}" ]; then
  PDS_AUTOSTART_EXE=$self
  export PDS_AUTOSTART_EXE
fi

# The sidecar runs `npx tsx` and FUSE probing needs fusermount3 from the
# system. Keep the caller's PATH and only supply the standard directories
# when it is empty.
PATH=${PATH:-/usr/local/bin:/usr/bin:/bin}
export PATH

: "${GSK_RENDERER:=cairo}"
export GSK_RENDERER

exec "$app_dir/ProtonDriveSync" "$@"
