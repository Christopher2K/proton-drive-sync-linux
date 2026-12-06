{
  description = "proton-drive-sync — sync a local folder with Proton Drive (unofficial, Linux desktop app: NSH shell + Rust/Go engines)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs =
    { self, nixpkgs }:
    let
      # The app is Linux-only (GTK4/WebKitGTK on Linux); no darwin systems are
      # exposed — evaluating on a Mac yields "attribute not found" by design.
      systems = [ "x86_64-linux" ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
      pkgsFor =
        system:
        import nixpkgs {
          inherit system;
        };
    in
    {
      packages = forAllSystems (
        system:
        let
          pkgs = pkgsFor system;
        in
        rec {
          # Node.js sidecar (official Proton Drive SDK), with its patched npm
          # dependency tree. A runtime dependency of the app package.
          sidecar = pkgs.callPackage ./nix/sidecar.nix {
            inherit self;
            nodejs = pkgs.nodejs_22;
          };

          # Rust sync engine (pds-engine), the packaged default. Exposed
          # standalone too; the Go engine remains staged in the app tree for
          # the one-release rollback.
          pds-engine = pkgs.callPackage ./nix/engine-rs.nix { inherit self; };

          # Portable release engine: same crate and Cargo.lock, cross-built
          # against musl so the binary has no Nix-store interpreter or shared
          # library dependencies. Used by scripts/build-engine-rs-musl.sh and
          # `nix build .#pds-engine-musl`; the Nix app package keeps the
          # ordinary `pds-engine` derivation above.
          pds-engine-musl = pkgs.callPackage ./nix/engine-rs.nix {
            inherit self;
            portable = true;
            rustPlatform = pkgs.pkgsCross.musl64.rustPlatform;
          };

          # Cross toolchain used by scripts/build-engine-rs-musl.sh when a
          # local Nix machine has rustup but no system musl-gcc.
          musl-toolchain = pkgs.pkgsCross.musl64.stdenv.cc;

          # Desktop app (NSH runner + nsh bundle) + both sync engines + the
          # sidecar, wrapped so the default (Rust) engine and sidecar are
          # discovered and Node/FUSE are on PATH. Go stays packaged for the
          # one-release rollback.
          proton-drive-sync = pkgs.callPackage ./nix/package.nix {
            inherit self sidecar;
          };
          default = proton-drive-sync;
        }
      );

      apps = forAllSystems (
        system:
        let
          pkg = self.packages.${system}.proton-drive-sync;
        in
        {
          proton-drive-sync = {
            type = "app";
            program = "${pkg}/bin/proton-drive-sync";
          };
          # The Rust engine has a standalone derivation, so direct runs do not
          # depend on the pinned NSH release artifact. pds-engine-go stays
          # available from the app tree for rollback drills.
          pds-engine = {
            type = "app";
            program = "${self.packages.${system}.pds-engine}/bin/pds-engine";
          };
          pds-engine-musl = {
            type = "app";
            program = "${self.packages.${system}.pds-engine-musl}/bin/pds-engine";
          };
          pds-engine-go = {
            type = "app";
            program = "${pkg}/lib/proton-drive-sync/pds-engine-go";
          };
          default = self.apps.${system}.proton-drive-sync;
        }
      );

      devShells = forAllSystems (system: {
        default = (pkgsFor system).callPackage ./nix/devshell.nix { };
      });

      checks = forAllSystems (system: {
        # `nix flake check` builds the packaged NSH app from the pinned
        # release artifact (nix/release.nix) and the default Rust engine. The
        # Go/Rust and sidecar test suites run in CI via `devenv test` instead —
        # the sandbox lacks /dev/fuse, which the engines' kernel-FUSE e2e tests
        # need.
        proton-drive-sync = self.packages.${system}.proton-drive-sync;
        pds-engine = self.packages.${system}.pds-engine;
        sidecar = self.packages.${system}.sidecar.overrideAttrs {
          doCheck = true;
          # Same suite `npm test` runs locally and in CI.
          checkPhase = ''
            runHook preCheck
            npx tsx src/eventLoop.test.ts
            runHook postCheck
          '';
        };
      });
    };
}
