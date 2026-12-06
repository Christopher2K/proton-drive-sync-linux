{
  pkgs,
  lib ? pkgs.lib,
}:

# Minimal contributor shell mirroring devenv.nix (the dev environment remains
# devenv-based; this exists so `nix develop` works on machines without it).
# Only exposed on linux systems — the app does not build on darwin.
let
  # Pinned NSH 0.7.2 runner used by `nsh check`, `nsh test` and `nsh build`.
  nsh = import ./nsh.nix { inherit pkgs lib; };

  # NSH's GTK4/WebKitGTK host plus the sync engines' FUSE runtime.
  runtimeLibs = with pkgs; [
    alsa-lib
    dbus
    fontconfig
    freetype
    fuse3
    gdk-pixbuf
    glib
    gsettings-desktop-schemas
    gtk4
    libayatana-appindicator
    libx11
    libxcb
    libXcursor
    libXrandr
    libXi
    libxkbcommon
    wayland
    wayland-protocols
    webkitgtk_6_0
  ];
in
pkgs.mkShell {
  packages = [
    # Same Go compiler as devenv and CI (engine-go declares go 1.26).
    pkgs.go_1_27

    # NSH app toolchain: the pinned runner plus Rust for ext/pds-native.
    nsh
    pkgs.bun
    pkgs.cargo
    pkgs.clippy
    pkgs.pkg-config
    pkgs.rustc
    pkgs.rustfmt
    pkgs.rust-analyzer

    # Engine/sidecar tooling.
    pkgs.git
    pkgs.nodejs_22
    pkgs.sqlite

    # Formatting/packaging checks used by the repo.
    pkgs.nixfmt
    pkgs.patchelf
  ]
  ++ runtimeLibs;

  env = {
    SSL_CERT_FILE = "${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt";
    # NSH/WebKit acceptance runs use the cairo renderer.
    GSK_RENDERER = "cairo";
    # The runner dlopens WebKitGTK and friends; Nix does not expose those
    # .so files on the default loader path.
    LD_LIBRARY_PATH = lib.makeLibraryPath runtimeLibs;
  };

  shellHook = ''
    echo "proton-drive-sync nix develop (node $(node --version), go $(go version | cut -d' ' -f3), nsh $(nsh --version | cut -d' ' -f2))"
    echo "Run 'nsh check', 'nsh test', or 'nsh run' from the repository root."
  '';
}
