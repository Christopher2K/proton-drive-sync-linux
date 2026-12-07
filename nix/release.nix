# Pinned NSH release artifacts for the packaged desktop app.
#
# The Nix package installs the self-contained tree produced by the release
# workflow (`nsh package --target linux` + `packaging/linux/stage-nsh.sh`):
# the NSH runner, its `nsh/` bundle, the Rust sync engine, and the vendored
# Node sidecar. It does not rebuild the NSH runner inside the Nix sandbox:
# `nsh package` drives Cargo, which resolves the ~650-crate NSH runtime from
# crates.io (the generated `.nsh/rust/Cargo.lock` has ~6.7k lines and 648
# packages), and the repository vendors none of it. Nix's sandbox has no
# network and there is no `nsh` build helper or cargo-deps pin to feed it, so
# a source build would require inventing a large fixed-output vendoring step.
# See nix/package.nix.
#
# The release host publishes one tarball per platform from
# .github/workflows/release.yml. The published asset's SRI hash is pinned
# below. For a local, unpublished NSH package use the override instead:
#
#   PDS_ARTIFACT=/path/to/app.tar.gz nix build --impure .#proton-drive-sync
#
# or point it at the `nsh package` output directory (absolute path):
#
#   PDS_ARTIFACT="$PWD/.nsh/out/Proton Drive Sync" nix build --impure .#proton-drive-sync
#
# The version is supplied by nix/package.nix so the single product version
# still lives there (scripts/check-versions.sh reads it).
{ version }:

let
  tag = "v${version}";
  baseUrl = "https://github.com/Christopher2K/proton-drive-sync-linux/releases/download/${tag}";
  releaseHash = "sha256-bsiMDO6PVIVV7lKnHjb4Aj9yzFqeGWd1qWYus2IoLv0=";

  mkArtifact =
    arch: hash:
    let
      artifact = "proton-drive-sync-${version}-${arch}.tar.xz";
    in
    {
      inherit artifact hash;
      url = "${baseUrl}/${artifact}";
    };
in
{
  inherit tag;

  artifacts = {
    # Release tarball built by .github/workflows/release.yml.
    x86_64-linux = mkArtifact "amd64" releaseHash;
  };
}
