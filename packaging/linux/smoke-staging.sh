#!/usr/bin/env bash
# Offline smoke test for a staged install tree.
#
# Needs no Proton account, browser, display, or kernel FUSE mount. It checks:
#
#   1. both engines are present, distinct, and answer --help;
#   2. the packaged launcher defaults PDS_ENGINE_BIN to the Rust sibling and
#      forwards explicit PDS_ENGINE_BIN/PDS_SIDECAR_DIR overrides — both the
#      explicit Go rollback and an explicit Rust override;
#   3. each staged engine starts against an isolated root, serves the control
#      socket, answers Hello with a Snapshot, and exits cleanly on Shutdown.
#
# The Go engine runs its protocol stub when the sidecar command is missing.
# The Rust engine requires a live sidecar, so a tiny scripted JSON-RPC stub is
# generated in the temporary directory (auth.status -> logged out). Neither
# engine contacts Proton in this smoke.
#
# Usage: packaging/linux/smoke-staging.sh <staging-dir>
set -euo pipefail

fail() { echo "smoke-staging: $*" >&2; exit 1; }

if [ "$#" -ne 1 ]; then
  echo "usage: $0 <staging-dir>" >&2
  exit 2
fi

staging=$1
app_dir="$staging/lib/proton-drive-sync"
launcher="$staging/bin/proton-drive-sync"
engine_go="$app_dir/pds-engine-go"
engine_rust="$app_dir/pds-engine"

[ -x "$launcher" ] || fail "missing launcher: $launcher"
[ -x "$engine_go" ] || fail "missing Go engine: $engine_go"
[ -x "$engine_rust" ] || fail "missing Rust engine: $engine_rust"
command -v python3 >/dev/null 2>&1 \
  || fail "python3 is required for the socket/engine smoke"

tmp="$(mktemp -d)"
cleanup() {
  rm -rf "$tmp"
}
trap cleanup EXIT

# --- 1. independent executable and --help checks -----------------------------
[ -x "$engine_go" ] || fail "Go engine is not executable: $engine_go"
"$engine_go" --help >/dev/null 2>&1 || fail "Go engine --help failed"
[ -x "$engine_rust" ] || fail "Rust engine is not executable: $engine_rust"
"$engine_rust" --help >/dev/null 2>&1 || fail "Rust engine --help failed"
if cmp -s "$engine_go" "$engine_rust"; then
  fail "the staged Go and Rust engines are the same file"
fi

# --- 2. launcher default, explicit rollback, and explicit selection ---------
prefix="$tmp/prefix"
mkdir -p "$prefix/bin" "$prefix/lib/proton-drive-sync"
install -m755 "$launcher" "$prefix/bin/proton-drive-sync"

# Stand-in for the NSH runner: prints the environment the launcher resolved.
cat > "$prefix/lib/proton-drive-sync/ProtonDriveSync" <<'RUNNER'
#!/bin/sh
printf 'ENGINE=%s\nSIDECAR=%s\nAUTOSTART=%s\nARGS=%s\n' \
  "$PDS_ENGINE_BIN" "$PDS_SIDECAR_DIR" "$PDS_AUTOSTART_EXE" "$*"
RUNNER
chmod 755 "$prefix/lib/proton-drive-sync/ProtonDriveSync"

expect_contains() { # <description> <output> <needle>
  case "$2" in
    *"$3"*) ;;
    *) fail "$1: expected '$3' in: $2" ;;
  esac
}

default_out="$(
  env -u PDS_ENGINE_BIN -u PDS_SIDECAR_DIR -u PDS_AUTOSTART_EXE \
    "$prefix/bin/proton-drive-sync" --smoke-arg
)"
expect_contains "launcher default engine is Rust" "$default_out" \
  "ENGINE=$prefix/lib/proton-drive-sync/pds-engine"
expect_contains "launcher default sidecar" "$default_out" \
  "SIDECAR=$prefix/lib/proton-drive-sync/sidecar"
expect_contains "launcher forwards arguments" "$default_out" "ARGS=--smoke-arg"

# Rollback drill: an explicit PDS_ENGINE_BIN pointing back at Go must win.
go_override_out="$(
  env -u PDS_SIDECAR_DIR -u PDS_AUTOSTART_EXE \
    PDS_ENGINE_BIN="$prefix/lib/proton-drive-sync/pds-engine-go" \
    "$prefix/bin/proton-drive-sync"
)"
expect_contains "launcher honors the explicit Go rollback override" \
  "$go_override_out" "ENGINE=$prefix/lib/proton-drive-sync/pds-engine-go"

# Explicit Rust override must still beat the launcher's Rust default (for
# example a caller pointing at a different Rust build).
rust_out="$(
  env -u PDS_SIDECAR_DIR -u PDS_AUTOSTART_EXE \
    PDS_ENGINE_BIN="$prefix/lib/proton-drive-sync/pds-engine" \
    "$prefix/bin/proton-drive-sync"
)"
expect_contains "launcher honors the explicit Rust PDS_ENGINE_BIN override" "$rust_out" \
  "ENGINE=$prefix/lib/proton-drive-sync/pds-engine"

sidecar_out="$(
  env -u PDS_ENGINE_BIN -u PDS_AUTOSTART_EXE \
    PDS_SIDECAR_DIR="$prefix/custom-sidecar" \
    "$prefix/bin/proton-drive-sync"
)"
expect_contains "launcher honors the PDS_SIDECAR_DIR override" "$sidecar_out" \
  "SIDECAR=$prefix/custom-sidecar"

# --- 3. real engine start/Hello/Shutdown smoke -------------------------------
fake_sidecar="$tmp/fake-sidecar.py"
cat > "$fake_sidecar" <<'SIDECAR'
#!/usr/bin/env python3
"""Minimal NDJSON JSON-RPC stub: auth.status reports a signed-out session."""
import json
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        request = json.loads(line)
    except json.JSONDecodeError:
        continue
    if "id" not in request:
        continue
    method = request.get("method")
    result = {"loggedIn": False} if method == "auth.status" else {}
    sys.stdout.write(
        json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}) + "\n"
    )
    sys.stdout.flush()
SIDECAR

socket_smoke="$tmp/socket-smoke.py"
cat > "$socket_smoke" <<'CLIENT'
"""Connect to an engine control socket, Hello -> Snapshot, Shutdown."""
import json
import os
import socket
import sys
import time

path = sys.argv[1]
deadline = time.monotonic() + 20

while not os.path.exists(path):
    if time.monotonic() > deadline:
        sys.exit(f"smoke: control socket did not appear: {path}")
    time.sleep(0.05)

connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
connection.settimeout(10)
connection.connect(path)
stream = connection.makefile("rb")

try:
    connection.sendall(b'{"cmd":"Hello"}\n')
    saw_snapshot = False
    while time.monotonic() < deadline:
        line = stream.readline()
        if not line:
            break
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        if message.get("update") == "Snapshot":
            saw_snapshot = True
            break
    if not saw_snapshot:
        sys.exit("smoke: no Snapshot after Hello")

    connection.sendall(b'{"cmd":"Shutdown"}\n')
    while time.monotonic() < deadline:
        line = stream.readline()
        if not line:
            break
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        if message.get("update") == "Exited":
            break
finally:
    stream.close()
    connection.close()
CLIENT

run_engine() { # <label> <binary> <sidecar-cmd>
  label=$1
  binary=$2
  sidecar_cmd=$3
  dir="$tmp/$label"
  root="$dir/root"
  sock="$dir/engine.sock"
  mkdir -p "$dir/home" "$dir/xdg-data" "$dir/xdg-run" "$root"

  timeout 60 env -i \
    HOME="$dir/home" \
    PATH="$PATH" \
    XDG_DATA_HOME="$dir/xdg-data" \
    XDG_RUNTIME_DIR="$dir/xdg-run" \
    PDS_SYNC_MODE=mirror \
    "$binary" \
    --root "$root" \
    --socket "$sock" \
    --sidecar-cmd "$sidecar_cmd" \
    >"$dir/engine.out" 2>"$dir/engine.err" &
  engine_pid=$!

  if ! python3 "$socket_smoke" "$sock"; then
    echo "smoke-staging: $label engine failed; stderr follows" >&2
    cat "$dir/engine.err" >&2 || true
    kill "$engine_pid" 2>/dev/null || true
    wait "$engine_pid" 2>/dev/null || true
    fail "$label engine did not complete the control-socket smoke"
  fi

  status=0
  wait "$engine_pid" || status=$?
  if [ "$status" -ne 0 ]; then
    echo "smoke-staging: $label engine exited $status; stderr follows" >&2
    cat "$dir/engine.err" >&2 || true
    fail "$label engine did not exit cleanly after Shutdown"
  fi
  [ ! -e "$sock" ] || fail "$label engine left its control socket behind"
}

# The Go engine falls back to its protocol-identical stub when the sidecar is
# unavailable; the Rust engine needs the explicit stub above.
run_engine go "$engine_go" "$tmp/missing-sidecar"
run_engine rust "$engine_rust" "python3 $fake_sidecar"

echo "smoke-staging: launcher default (Rust), explicit Go rollback, explicit Rust override, and both engines are valid"
