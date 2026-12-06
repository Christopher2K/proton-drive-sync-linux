{
  lib,
  rustPlatform,
  self,
  # When true, request Rust's static CRT for the musl target. The Nix
  # pkgsCross.musl64 toolchain is dynamic by default; release artifacts must
  # not carry a /nix/store interpreter.
  portable ? false,
}:

# Rust sync engine (`pds-engine`), the packaged default during the W5
# coexistence wave. Built from the standalone `engine-rs` crate and its
# committed Cargo.lock. The Go engine stays staged beside it for the
# one-release rollback. Engine tests run through `devenv test`; the
# kernel-FUSE and process batteries need /dev/fuse plus a setuid
# `fusermount3`, which the Nix sandbox lacks.
#
# flake.nix reuses this derivation with pkgsCross.musl64.rustPlatform for
# `pds-engine-musl`, the statically linked engine used by release/staging.
# The ordinary `pds-engine` output stays GNU/Nix-store-linked for NixOS and
# local `nix run` use.
let
  # Single product version (scripts/release.sh mirrors it from
  # sidecar/package.json; scripts/check-versions.sh enforces it).
  version = "0.6.4";
in
rustPlatform.buildRustPackage {
  pname = "pds-engine";
  inherit version;

  src = "${self}/engine-rs";

  # `cargoLock.lockFile` pins every crate to the versions Go and Rust
  # coexistence were verified against; do not switch to a bare `cargoHash`.
  cargoLock.lockFile = "${self}/engine-rs/Cargo.lock";

  # FUSE/process tests require /dev/fuse and fusermount3 (not sandboxable).
  doCheck = false;

  env = lib.optionalAttrs portable {
    # Target-only flags: host build scripts (proc macros) keep the default.
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_RUSTFLAGS = "-C target-feature=+crt-static";
  };

  meta = {
    description = "Rust sync engine for proton-drive-sync";
    homepage = "https://github.com/Christopher2K/proton-drive-sync-linux";
    license = lib.licenses.mit;
    mainProgram = "pds-engine";
    platforms = lib.platforms.linux;
  };
}
