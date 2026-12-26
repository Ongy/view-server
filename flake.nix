{
  description = "view-server: Rust video view-queue web server driven via Chrome DevTools Protocol";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      supportedSystems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forAllSystems = nixpkgs.lib.genAttrs supportedSystems;
    in
    {
      packages = forAllSystems (system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
          viewServer = pkgs.rustPlatform.buildRustPackage {
            pname = "view-server";
            version = "0.1.0";
            src = ./.;
            cargoLock.lockFile = ./Cargo.lock;
            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [ pkgs.openssl ];
            meta.mainProgram = "view-server";
          };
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
          default = viewServer;
          view-server = viewServer;
          manual-test = manualTest;
        });

      apps = forAllSystems (system: {
        default = {
          type = "app";
          program = "${self.packages.${system}.default}/bin/view-server";
          meta.description = "Run view-server";
        };
        manual-test = {
          type = "app";
          program = "${self.packages.${system}.manual-test}/bin/view-server-manual-test";
          meta.description = "Run view-server with debug logging against an already-running Chromium CDP endpoint";
        };
      });

      devShells = forAllSystems (system:
        let
          pkgs = nixpkgs.legacyPackages.${system};
        in
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              rustc
              cargo
              clippy
              rustfmt
              rust-analyzer
              pkg-config
              openssl
            ];

            RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
          };
        });
    };
}
