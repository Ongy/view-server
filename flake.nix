{
  description = "view-server: Rust video view-queue web server driven via Chrome DevTools Protocol";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    crane.url = "github:ipetkov/crane";
  };

  outputs = { self, nixpkgs, crane }:
    let
      supportedSystems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forAllSystems = nixpkgs.lib.genAttrs supportedSystems;

      mkProject = system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          craneLib = crane.mkLib pkgs;

          src = pkgs.lib.fileset.toSource {
            root = ./.;
            fileset = pkgs.lib.fileset.unions [
              (craneLib.fileset.commonCargoSources ./.)
              ./static
            ];
          };

          commonArgs = {
            inherit src;
            strictDeps = true;
            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [ pkgs.openssl ];
          };

          cargoArtifacts = craneLib.buildDepsOnly commonArgs;

          viewServer = craneLib.buildPackage (commonArgs // {
            inherit cargoArtifacts;
            meta.mainProgram = "view-server";
          });

          manualTest = pkgs.writeShellApplication {
            name = "view-server-manual-test";
            runtimeInputs = [
              viewServer
              pkgs.curl
            ];
            text = ''
              CDP_URL="''${CDP_URL:-http://127.0.0.1:9222}"
              BIND_ADDR="''${BIND_ADDR:-127.0.0.1:3000}"
              export RUST_LOG="''${RUST_LOG:-view_server=debug,chromiumoxide=warn}"

              if ! curl -fsS "''${CDP_URL%/}/json/version" >/dev/null 2>&1; then
                echo "Warning: CDP endpoint ''${CDP_URL} is not reachable yet." >&2
                echo "Start Chromium with: chromium --remote-debugging-port=9222 --autoplay-policy=no-user-gesture-required" >&2
              fi

              echo "Web UI:       http://''${BIND_ADDR}"
              echo "CDP endpoint: ''${CDP_URL}"

              exec view-server --bind "$BIND_ADDR" --cdp-url "$CDP_URL" "$@"
            '';
          };
        in
        {
          inherit pkgs craneLib commonArgs cargoArtifacts viewServer manualTest;
        };
    in
    {
      packages = forAllSystems (system:
        let
          p = mkProject system;
        in
        {
          default = p.viewServer;
          view-server = p.viewServer;
          manual-test = p.manualTest;
        });

      apps = forAllSystems (system:
        let
          p = mkProject system;
        in
        {
          default = {
            type = "app";
            program = "${p.viewServer}/bin/view-server";
            meta.description = "Run view-server";
          };
          manual-test = {
            type = "app";
            program = "${p.manualTest}/bin/view-server-manual-test";
            meta.description = "Run view-server with debug logging against an already-running Chromium CDP endpoint";
          };
        });

      checks = forAllSystems (system:
        let
          p = mkProject system;
        in
        {
          view-server = p.viewServer;
          clippy = p.craneLib.cargoClippy (p.commonArgs // {
            inherit (p) cargoArtifacts;
            cargoClippyExtraArgs = "--all-targets -- --deny warnings";
          });
        });

      devShells = forAllSystems (system:
        let
          p = mkProject system;
        in
        {
          default = p.craneLib.devShell {
            checks = self.checks.${system};
            packages = [
              p.pkgs.rust-analyzer
            ];
            RUST_SRC_PATH = "${p.pkgs.rustPlatform.rustLibSrc}";
          };
        });
    };
}
