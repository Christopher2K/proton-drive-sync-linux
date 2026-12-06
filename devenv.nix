{
  pkgs,
  lib,
  ...
}:

let
  # NSH 0.7.2 desktop shell toolchain, pinned in nix/nsh.nix.
  nshPackage = import ./nix/nsh.nix { inherit pkgs lib; };

  # Everything the Linux desktop app needs. Kept behind stdenv.isLinux so
  # the environment still evaluates on the macOS host (which is not a build
  # target anymore — see AGENT.md). The NSH runner links GTK4 and loads
  # WebKitGTK at runtime; the Go engine uses go-fuse (pure Go, FUSE via
  # `/dev/fuse` + `fusermount3` at runtime).
  linuxPackages = with pkgs; [
    alsa-lib
    dbus
    fontconfig
    freetype
    fuse3
    gdk-pixbuf
    glib
    gsettings-desktop-schemas
    gtk3
    libayatana-appindicator
    libx11
    libxcb
    libXcursor
    libXrandr
    libXi
    libxkbcommon
    wayland
    wayland-protocols
  ];

  # NSH's GTK4/WebKitGTK host; the shell uses NSH's own runner.
  nshRuntime = with pkgs; [
    gtk4
    webkitgtk_6_0
  ];
in
{
  # The NSH app under `app/` uses the pinned NSH 0.7.2 toolchain
  # (nix/nsh.nix), Bun for its local Biome dependency, and Rust for the thin
  # native adapter in `ext/pds-native`. MyGo remains the production rollback
  # shell for one release.

  languages.rust = {
    enable = true;
  };

  packages =
    with pkgs;
    [
      git
      # Go toolchain for engine-go (module declares go 1.26). Pinned minor
      # so devenv and CI use the same compiler with no GOTOOLCHAIN download.
      go_1_27
      # Release/CI tooling: git-cliff generates CHANGELOG.md from conventional
      # commits (scripts/release.sh); actionlint + shellcheck validate the
      # workflows and release scripts; gh opens the release PR.
      actionlint
      gh
      git-cliff
      nodejs_22
      shellcheck
      sqlite
      # NSH shell toolchain: pinned runner plus its Bun/Biome tooling.
      nshPackage
      bun
    ]
    ++ lib.optionals pkgs.stdenv.isLinux (linuxPackages ++ nshRuntime);

  env = {
    SSL_CERT_FILE = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";
    # The NSH runner loads GTK4/WebKitGTK and the Go engine's FUSE support at
    # runtime. NixOS does not expose those .so files on the default loader
    # path, so make the full runtime library set visible via LD_LIBRARY_PATH.
    LD_LIBRARY_PATH = lib.makeLibraryPath (linuxPackages ++ nshRuntime);
  }
  // lib.optionalAttrs pkgs.stdenv.isLinux {
    # Keep NSH/WebKit rendering consistent on Linux hosts.
    GSK_RENDERER = "cairo";
  };

  enterShell = ''
    echo "proton-drive-sync devenv (node $(node --version), go $(go version | cut -d' ' -f3), nsh $(nsh --version | cut -d' ' -f2))"
  '';

  scripts = {
    # Go engine leg: same command `devenv test` runs via enterTest below.
    # -short skips the kernel-FUSE e2e and live-backend tests (~90s battery).
    engine-go-test.exec = ''
      (cd "$DEVENV_ROOT/engine-go" && go vet ./... && go test ./... -short)
    '';

    # Rust engine leg: formatting, lints, and the unit/integration battery.
    # Kernel-FUSE tests self-skip when /dev/fuse or fusermount3 is missing.
    engine-rs-test.exec = ''
      (cd "$DEVENV_ROOT/engine-rs" && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked --all-targets)
    '';

    sidecar-install.exec = ''
      cd "$DEVENV_ROOT/sidecar" && npm ci
    '';

    sidecar-test.exec = ''
      cd "$DEVENV_ROOT/sidecar" && npm ci --no-audit --no-fund && npm run typecheck && npm test
    '';

    # NSH shell: typecheck/contract checks and the TSX/headless test suite
    # (which also compiles and tests ext/pds-native through NSH).
    nsh-check.exec = ''
      cd "$DEVENV_ROOT" && nsh check
    '';

    nsh-test.exec = ''
      cd "$DEVENV_ROOT" && nsh test
    '';

    # The native adapter's own Rust checks, independent of the NSH runner.
    native-check.exec = ''
      cd "$DEVENV_ROOT/ext/pds-native" && cargo fmt --check && cargo check --all-targets
    '';
  };

  # `devenv test` — used locally and by CI. Runs the Go and Rust engine legs,
  # sidecar checks, the differential testkit, NSH checks/tests, and native
  # formatting/compile checks in the pinned environment.
  enterTest = ''
    (cd engine-go && go vet ./... && go test ./... -short)
    (cd engine-rs && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked --all-targets)
    (cd sidecar && npm ci --no-audit --no-fund && npm run typecheck && npm test)
    bun test testkit/test
    nsh check
    nsh test
    (cd ext/pds-native && cargo fmt --check && cargo check --all-targets)
  '';
}
