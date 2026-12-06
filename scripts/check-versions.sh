#!/usr/bin/env bash
# Verify that every place carrying a product version agrees.
#
# The single source of truth is `version` in sidecar/package.json. Kept in
# sync by `scripts/release.sh`; this script fails loudly if a bump missed one
# of the mirrored sites (run by CI on every push/PR).
#
# Checked product-version sites:
#   sidecar/package.json              "version"                  (source of truth)
#   sidecar/src/config.ts             APP_VERSION (x-pm-appversion: external-drive-
#                                     proton_drive_sync@<semver>-<channel>, Proton
#                                     compliance format — see AGENT.md hard rule 2)
#   mygo-shell/mygo.json              "version" (rollback shell, kept in tree)
#   mygo-shell/version.go             fallback when MyGo metadata is unavailable
#   nix/package.nix                   version
#   nix/sidecar.nix                   version
#   nix/engine-rs.nix                 version (staged pds-engine derivation)
#   nsh.json                          "version" and "build" (positive integer)
#   nsh.lock                          local package versions/paths
#   ext/pds-native/Cargo.toml         package version
#   ext/pds-native/Cargo.lock         pds-native package version
#   engine-rs/Cargo.toml              pds-engine package version
#   engine-rs/Cargo.lock              pds-engine package version
#
# The NSH toolchain (0.7.x) is deliberately separate from the product
# version. Its pin must agree in:
#   nsh.json                          "nsh": "=0.7.2"
#   nix/nsh.nix                       nshVersion
#   .github/workflows/{ci,release}.yml  NSH_VERSION
#   ext/pds-native/Cargo.toml         nsh-core dependency
#   ext/pds-native/Cargo.lock         nsh-core and nsh-macros versions

set -euo pipefail

cd "$(dirname "$0")/.."

fail() { echo "check-versions: $*" >&2; exit 1; }

version="$(sed -n 's/.*"version": *"\([^"]*\)".*/\1/p' sidecar/package.json | head -n1)"
[ -n "$version" ] || fail "could not read version from sidecar/package.json"

check() { # <description> <file> <expected-line-content>
  local desc="$1" file="$2" want="$3"
  grep -qF -- "$want" "$file" \
    || fail "$desc in $file is out of sync (want: $want)"
}

appversion="$(sed -n 's/^export const APP_VERSION = "external-drive-proton_drive_sync@\(.*\)";$/\1/p' sidecar/src/config.ts | head -n1)"
[ -n "$appversion" ] || fail "could not read APP_VERSION from sidecar/src/config.ts"
# Proton expects exactly one `-<channel>` suffix after the semver; the version
# itself must be plain (a prerelease like 0.2.0-rc.1 would produce two dashes).
case "$version" in
  *-*) fail "product version '$version' contains a prerelease suffix; \
APP_VERSION allows only one -<channel> (e.g. ${version%-*}-alpha)" ;;
esac
[ "$appversion" = "$version-alpha" ] \
  || fail "APP_VERSION is '$appversion', want '$version-alpha' (bump the channel only when distribution changes)"

check "mygo-shell/mygo.json version" mygo-shell/mygo.json '"version": "'"$version"'",'
check "mygo-shell/version.go fallback" mygo-shell/version.go 'return "'"$version"'"'
check "nix/package.nix version" nix/package.nix 'version = "'"$version"'";'
check "nix/sidecar.nix version" nix/sidecar.nix 'version = "'"$version"'";'
check "nix/engine-rs.nix version" nix/engine-rs.nix 'version = "'"$version"'";'

# --- NSH app manifest, lock, and native crate --------------------------------
python3 - "$version" <<'PY'
import json
import sys

version = sys.argv[1]

with open("nsh.json", encoding="utf-8") as handle:
    manifest = json.load(handle)

if manifest.get("version") != version:
    raise SystemExit(
        f"check-versions: nsh.json version is {manifest.get('version')!r}, want {version!r}"
    )
if manifest.get("id") != "dev.christopher2k.protondrivesync":
    raise SystemExit(
        "check-versions: nsh.json id must be dev.christopher2k.protondrivesync"
    )

build = manifest.get("build")
if not isinstance(build, int) or isinstance(build, bool) or build < 1:
    raise SystemExit(
        f"check-versions: nsh.json build must be a positive integer, got {build!r}"
    )

with open("nsh.lock", encoding="utf-8") as handle:
    lock = json.load(handle)

if lock.get("version") != 2:
    raise SystemExit(
        f"check-versions: nsh.lock version must be 2, got {lock.get('version')!r}"
    )

packages = lock.get("packages", [])
dependencies = manifest.get("dependencies", {})
by_name = {package.get("name"): package for package in packages}

for name, dependency in dependencies.items():
    if not isinstance(dependency, dict) or "path" not in dependency:
        continue
    package = by_name.get(name)
    if package is None:
        raise SystemExit(f"check-versions: nsh.lock is missing package {name!r}")
    if package.get("path") != dependency["path"]:
        raise SystemExit(
            f"check-versions: nsh.lock path for {name!r} is {package.get('path')!r}, "
            f"want {dependency['path']!r}"
        )
    if package.get("version") != version:
        raise SystemExit(
            f"check-versions: nsh.lock version for {name!r} is {package.get('version')!r}, "
            f"want {version!r}"
        )

for package in packages:
    if package.get("name") not in dependencies:
        raise SystemExit(
            f"check-versions: nsh.lock has stale package {package.get('name')!r}"
        )
PY

check "ext/pds-native/Cargo.toml package version" \
  ext/pds-native/Cargo.toml 'version = "'"$version"'"'

cargo_lock_package_version() { # <lockfile> <package-name>
  python3 - "$1" "$2" <<'PY'
import re
import sys

path, name = sys.argv[1], sys.argv[2]
with open(path, encoding="utf-8") as handle:
    text = handle.read()
match = re.search(
    r'\[\[package\]\]\nname = "' + re.escape(name) + r'"\nversion = "([^"]+)"',
    text,
)
print(match.group(1) if match else "")
PY
}

cargo_pds_version="$(cargo_lock_package_version ext/pds-native/Cargo.lock pds-native)"
[ -n "$cargo_pds_version" ] \
  || fail "could not read pds-native from ext/pds-native/Cargo.lock"
[ "$cargo_pds_version" = "$version" ] \
  || fail "ext/pds-native/Cargo.lock pds-native is '$cargo_pds_version', want '$version'"

check "engine-rs/Cargo.toml package version" \
  engine-rs/Cargo.toml 'version = "'"$version"'"'

cargo_engine_version="$(cargo_lock_package_version engine-rs/Cargo.lock pds-engine)"
[ -n "$cargo_engine_version" ] \
  || fail "could not read pds-engine from engine-rs/Cargo.lock"
[ "$cargo_engine_version" = "$version" ] \
  || fail "engine-rs/Cargo.lock pds-engine is '$cargo_engine_version', want '$version'"

# --- NSH toolchain pin (separate from the product version) -------------------
nsh_pin="$(python3 -c 'import json; print(json.load(open("nsh.json", encoding="utf-8"))["nsh"])')"
[ -n "$nsh_pin" ] || fail "could not read the nsh toolchain pin from nsh.json"
case "$nsh_pin" in
  =*) nsh_version=${nsh_pin#=} ;;
  *) fail "nsh.json \"nsh\" pin must be exact (e.g. \"=0.7.2\"), got '$nsh_pin'" ;;
esac
[ -n "$nsh_version" ] || fail "nsh.json \"nsh\" pin is empty"

check "nix/nsh.nix nshVersion" nix/nsh.nix 'nshVersion = "'"$nsh_version"'";'
check "release workflow NSH_VERSION" \
  .github/workflows/release.yml 'NSH_VERSION: "'"$nsh_version"'"'
check "CI workflow NSH_VERSION" \
  .github/workflows/ci.yml 'NSH_VERSION: "'"$nsh_version"'"'
check "ext/pds-native/Cargo.toml nsh-core pin" \
  ext/pds-native/Cargo.toml 'nsh-core = "='"$nsh_version"'"'

cargo_nsh_core="$(cargo_lock_package_version ext/pds-native/Cargo.lock nsh-core)"
cargo_nsh_macros="$(cargo_lock_package_version ext/pds-native/Cargo.lock nsh-macros)"
[ "$cargo_nsh_core" = "$nsh_version" ] \
  || fail "ext/pds-native/Cargo.lock nsh-core is '$cargo_nsh_core', want '$nsh_version'"
[ "$cargo_nsh_macros" = "$nsh_version" ] \
  || fail "ext/pds-native/Cargo.lock nsh-macros is '$cargo_nsh_macros', want '$nsh_version'"

echo "check-versions: all version sites agree on $version (NSH $nsh_version)"
