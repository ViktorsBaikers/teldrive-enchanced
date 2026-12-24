{ lib, stdenv, installShellFiles, buildGoModule, version, commit, buildDate, uiDist }:
buildGoModule {
  pname = "teldrive";
  inherit version;
  src = lib.cleanSourceWith {
    src = ../.;
    filter = path: _type:
      !(builtins.elem (baseNameOf path) [
        ".git"
        "bin"
        "result"
        "dist"
        "node_modules"
        "test-results"
      ]);
  };
  vendorHash = "sha256-/IerFBkXImnMW21aNDEOQcaXw3bEUpfTwrD4qcwk5wo=";
  subPackages = [ "cmd/teldrive" ];
  env.CGO_ENABLED = "0";
  tags = [ "validator_novalidatefn" ];
  ldflags = [
    "-s"
    "-w"
    "-X main.version=${version}"
    "-X main.commit=${commit}"
    "-X main.date=${buildDate}"
  ];
  preBuild = ''
    cp -r ${uiDist} ui/dist
    chmod -R u+w ui/dist
  '';
  doCheck = false;
  nativeBuildInputs = [ installShellFiles ];
  postInstall = lib.optionalString (stdenv.buildPlatform.canExecute stdenv.hostPlatform) ''
    installShellCompletion --cmd teldrive \
      --bash <($out/bin/teldrive completion bash) \
      --zsh <($out/bin/teldrive completion zsh) \
      --fish <($out/bin/teldrive completion fish)
  '';
}
