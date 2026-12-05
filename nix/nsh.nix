{
  pkgs,
  lib,
}:

let
  nshVersion = "0.7.2";
  nshSources = {
    x86_64-linux = {
      platform = "linux-x86_64";
      sha256 = "cb087e1e6afeb4ce4c2e70d8f803ccffe376b0a73d48605e492ec50fbbd45bec";
    };
    x86_64-darwin = {
      platform = "macos-x86_64";
      sha256 = "b90c0d60e28cf48576b0bd39f0273755288ab3b30dde7373bfa373247534796b";
    };
  };
  nshSource =
    nshSources.${pkgs.stdenv.hostPlatform.system}
      or (throw "NSH is not packaged for ${pkgs.stdenv.hostPlatform.system}");
in
pkgs.stdenv.mkDerivation {
  pname = "nsh";
  version = nshVersion;

  src = pkgs.fetchurl {
    url = "https://github.com/longbridge/nsh/releases/download/v${nshVersion}/nsh-${nshSource.platform}.tar.gz";
    inherit (nshSource) sha256;
  };
  sourceRoot = "nsh";

  nativeBuildInputs = lib.optionals pkgs.stdenv.hostPlatform.isLinux [ pkgs.autoPatchelfHook ];
  buildInputs = lib.optionals pkgs.stdenv.hostPlatform.isLinux [
    pkgs.gtk4
    pkgs.webkitgtk_6_0
  ];

  dontConfigure = true;
  dontBuild = true;

  installPhase = ''
    runHook preInstall
    mkdir -p $out/bin $out/lib
    cp -R . $out/lib/nsh
    ln -s $out/lib/nsh/bin/nsh $out/bin/nsh
    runHook postInstall
  '';
}
