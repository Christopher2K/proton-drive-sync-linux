{
  lib,
  pkgs,
  stdenv,
  fetchurl,
  makeWrapper,
  autoPatchelfHook,
  wrapGAppsHook4,
  nodejs_22,
  fuse3,
  sidecar,
  self,

  # NSH's GTK4/WebKitGTK host. The runner links GTK4 directly and loads the
  # WebKitGTK 6.0 webview plus the tray library at runtime, so all of them are
  # explicit runtime dependencies (autoPatchelf rewrites the runner RPATH).
  alsa-lib,
  gdk-pixbuf,
  glib,
  gsettings-desktop-schemas,
  gtk4,
  libayatana-appindicator,
  webkitgtk_6_0,
}:

# The NSH app is packaged from its release artifact, not rebuilt in the Nix
# sandbox. `nsh package` generates a Cargo workspace and resolves the NSH
# runtime from crates.io (~650 crates); the repository has no vendored registry
# or cargo-deps pin, and a sandbox build cannot fetch them. The artifact is the
# same self-contained tree the release workflow stages: NSH runner + nsh/
# bundle, with the Rust default engine, the Go rollback engine, and the Node
# sidecar supplied by this derivation.
# nix/release.nix pins the assets; PDS_ARTIFACT overrides them locally.
let
  # Single product version (mirrored to sidecar/package.json and the Nix
  # derivations by scripts/release.sh; scripts/check-versions.sh enforces it).
  version = "0.6.4";

  # Pinned release artifact (runner + nsh/ bundle). See nix/release.nix.
  release = import ./release.nix { inherit version; };
  artifact =
    release.artifacts.${stdenv.hostPlatform.system}
      or (throw "proton-drive-sync has no NSH release artifact for ${stdenv.hostPlatform.system}");

  # `nix build --impure .#proton-drive-sync` with PDS_ARTIFACT set tests the
  # wrapper against an archive that has not been published yet.
  localArtifact = builtins.getEnv "PDS_ARTIFACT";
  src =
    if localArtifact != "" then
      builtins.path {
        path = localArtifact;
        name = artifact.artifact;
      }
    else if artifact.hash == null then
      throw ''
        No NSH release artifact is pinned for ${stdenv.hostPlatform.system}.
        Build one with `nsh package --target linux` on a
        ${stdenv.hostPlatform.system} release host, publish it, and pin its
        hash in nix/release.nix — or test locally with:
          PDS_ARTIFACT=/path/to/app.tar.gz nix build --impure .#proton-drive-sync
      ''
    else
      fetchurl {
        inherit (artifact) url hash;
      };

  # Headless Go sync engine (engine-go module, cmd is the only binary). It is
  # staged as the one-release rollback engine; Rust is the packaged default.
  engine = pkgs.buildGoModule {
    pname = "pds-engine-go";
    inherit version;
    src = "${self}/engine-go";
    vendorHash = "sha256-i03QaLgcKLCk6Dztwod6Pu1jL/+zW+dndwmy3Hy7GhM=";
    ldflags = [
      "-s"
      "-w"
    ];
    env.CGO_ENABLED = "0";
    doCheck = false;
    subPackages = [ "cmd/pds-engine-go" ];
  };

  # Rust sync engine (engine-rs crate), the packaged default. Go stays beside
  # it for the one-release rollback, selected through PDS_ENGINE_BIN (not a UI
  # toggle).
  engineRust = pkgs.callPackage ./engine-rs.nix { inherit self; };

  # Libraries NSH loads through its GTK4 host, directly or via dlopen.
  runtimeLibs = [
    alsa-lib
    gdk-pixbuf
    glib
    gsettings-desktop-schemas
    gtk4
    libayatana-appindicator
    webkitgtk_6_0
  ];
in
stdenv.mkDerivation {
  pname = "proton-drive-sync";
  inherit version;
  inherit src;

  # The release artifact is a complete app tree, not source. Unpack it in
  # installPhase so the local directory override and the published tarball
  # share one path.
  dontUnpack = true;
  dontConfigure = true;
  dontBuild = true;

  nativeBuildInputs = [
    autoPatchelfHook
    makeWrapper
    wrapGAppsHook4
  ];

  buildInputs = runtimeLibs ++ [ stdenv.cc.cc.lib ];

  # autoPatchelf: the release runner was built outside the package's Nix
  # store, so its interpreter/RPATH point at the build host. Rewrite them to
  # this store's GTK4/WebKitGTK/GLib, and keep the dlopen-only libraries in
  # the RPATH as runtime dependencies.
  runtimeDependencies = runtimeLibs ++ [ stdenv.cc.cc.lib ];

  installPhase = ''
    runHook preInstall

    mkdir -p "$out/lib/proton-drive-sync" \
             "$out/bin" \
             "$out/share/applications" \
             "$out/share/metainfo" \
             "$out/share/icons/hicolor/scalable/apps" \
             "$out/share/icons/hicolor/1024x1024/apps"

    # The released tarball is the staged FHS tree (`lib/proton-drive-sync/…`);
    # the local override may point at the raw `nsh package` output (runner and
    # nsh/ at the archive root), at that directory, or at the staged tarball.
    unpack="$TMPDIR/proton-drive-sync-app"
    mkdir -p "$unpack"
    if [ -d "$src" ]; then
      cp -rT "$src" "$unpack"
    else
      # `tar -xf` auto-detects gzip and xz (the release tarball is .tar.xz).
      tar -xf "$src" -C "$unpack"
    fi

    appdir="$unpack"
    # Descend through a single top-level directory (the release tarball's
    # `proton-drive-sync-<version>-<arch>/` root).
    if [ ! -e "$unpack/ProtonDriveSync" ] && [ ! -e "$unpack/lib/proton-drive-sync/ProtonDriveSync" ]; then
      top="$(find "$unpack" -mindepth 1 -maxdepth 1 -type d | head -n1)"
      if [ -n "$top" ]; then
        appdir="$top"
      fi
    fi
    # The staged release tree keeps the app under lib/proton-drive-sync/.
    if [ ! -e "$appdir/ProtonDriveSync" ] && [ -e "$appdir/lib/proton-drive-sync/ProtonDriveSync" ]; then
      appdir="$appdir/lib/proton-drive-sync"
    fi
    if [ ! -e "$appdir/ProtonDriveSync" ]; then
      echo "no NSH runner (ProtonDriveSync) in the release artifact" >&2
      exit 1
    fi
    if [ ! -d "$appdir/nsh" ]; then
      echo "no NSH bundle directory (nsh/) next to the runner" >&2
      exit 1
    fi

    # Self-contained app tree: runner, its nsh/ bundle, both engines and the
    # Node sidecar all sit beside each other. pds-native discovers the engine
    # next to its own executable; the packaged sidecar is also exported
    # through PDS_SIDECAR_DIR below.
    cp -rT "$appdir/." "$out/lib/proton-drive-sync/"
    chmod +x "$out/lib/proton-drive-sync/ProtonDriveSync"
    install -Dm755 "${engineRust}/bin/pds-engine" "$out/lib/proton-drive-sync/pds-engine"
    install -Dm755 "${engine}/bin/pds-engine-go" "$out/lib/proton-drive-sync/pds-engine-go"
    # Replace any sidecar from the artifact with the Nix-built one (this is the
    # source of truth for the pinned npm dependency tree).
    rm -rf "$out/lib/proton-drive-sync/sidecar"
    mkdir -p "$out/lib/proton-drive-sync/sidecar"
    cp -rT "${sidecar}/lib/node_modules/proton-drive-sync-sidecar/." \
      "$out/lib/proton-drive-sync/sidecar/"

    # Desktop entry, AppStream metadata and icons, all under the real app id
    # as staged by packaging/linux/stage-nsh.sh. The desktop entry launches
    # this wrapper, so autostart and menu launches get the same environment.
    install -Dm644 "${self}/packaging/linux/dev.christopher2k.protondrivesync.desktop" \
      "$out/share/applications/dev.christopher2k.protondrivesync.desktop"
    sed "s/@VERSION@/${version}/g" \
      "${self}/packaging/linux/dev.christopher2k.protondrivesync.metainfo.xml" \
      > "$out/share/metainfo/dev.christopher2k.protondrivesync.metainfo.xml"
    install -Dm644 "${self}/packaging/linux/dev.christopher2k.protondrivesync.svg" \
      "$out/share/icons/hicolor/scalable/apps/dev.christopher2k.protondrivesync.svg"
    install -Dm644 "${self}/app/assets/icon.png" \
      "$out/share/icons/hicolor/1024x1024/apps/dev.christopher2k.protondrivesync.png"

    # The wrapper is a link to the real runner so wrapGAppsHook4 wraps it in
    # place. `os.Executable` then resolves to the lib directory, which is
    # where the engine sits for sibling discovery.
    ln -s ../lib/proton-drive-sync/ProtonDriveSync "$out/bin/proton-drive-sync"

    runHook postInstall
  '';

  # Appended before the gapps fixup hook runs. GSK_RENDERER=cairo keeps the
  # NSH webview on the same renderer the packaged acceptance used. Node runs
  # the TypeScript sidecar (`npx tsx src/index.ts`), and fuse3 provides
  # fusermount3 for placeholder mounts. PDS_AUTOSTART_EXE makes login entries
  # point at this wrapper, never at the unwrapped store binary.
  #
  # `--set-default` (not `--set`) lets a user or rollback drill override
  # PDS_ENGINE_BIN without editing the wrapper; Rust is the packaged default,
  # while pds-engine-go is installed beside it for the one-release rollback.
  postInstall = ''
    gappsWrapperArgs+=(
      --set GSK_RENDERER cairo
      --set-default PDS_ENGINE_BIN "$out/lib/proton-drive-sync/pds-engine"
      --set PDS_SIDECAR_DIR "$out/lib/proton-drive-sync/sidecar"
      --set PDS_AUTOSTART_EXE "$out/bin/proton-drive-sync"
      # NixOS's setuid helper must precede the non-setuid Nix fuse3 binary:
      # fuser selects the first fusermount3 on PATH when mounting placeholders.
      --prefix PATH : "/run/wrappers/bin:${
        lib.makeBinPath [
          nodejs_22
          fuse3
        ]
      }"
      --prefix LD_LIBRARY_PATH : "${lib.makeLibraryPath runtimeLibs}"
    )
  '';

  # Engine/sidecar tests run via `devenv test` (see devenv.nix enterTest), not
  # in the nix sandbox.
  doCheck = false;

  # Release smoke: both engines are staged and must each be independently
  # executable. Never pass both paths to one `test -x` — a missing Go
  # rollback binary would hide behind the present Rust one.
  doInstallCheck = true;
  installCheckPhase = ''
    runHook preInstallCheck
    for binary in pds-engine pds-engine-go; do
      test -x "$out/lib/proton-drive-sync/$binary"
      "$out/lib/proton-drive-sync/$binary" --help >/dev/null
    done
    runHook postInstallCheck
  '';

  meta = {
    description = "Sync a local folder with Proton Drive (unofficial Linux desktop app — NSH shell + Rust/Go sync engines + Node sidecar)";
    longDescription = ''
      proton-drive-sync is a Linux desktop app (NSH/TSX shell with a thin Rust
      native adapter) and headless sync engine that keep a local folder in sync
      with Proton Drive. The Rust engine is the packaged default; the Go engine
      is staged beside it for the one-release rollback selected with
      PDS_ENGINE_BIN. All Drive API traffic goes through a Node.js sidecar
      running the official Proton SDK. This is a third-party application not
      officially supported by Proton.
    '';
    homepage = "https://github.com/Christopher2K/proton-drive-sync-linux";
    license = lib.licenses.mit;
    mainProgram = "proton-drive-sync";
    platforms = lib.platforms.linux;
  };
}
