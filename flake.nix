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
            ] ++ pkgs.lib.optionals pkgs.stdenv.hostPlatform.isLinux [ pkgs.chromium ];
            text = ''
              CDP_PORT="''${CDP_PORT:-9222}"
              BIND_ADDR="''${BIND_ADDR:-127.0.0.1:3000}"
              CHROME_BIN="''${CHROME_BIN:-chromium}"
              PROFILE_DIR="''${VIEW_SERVER_PROFILE:-}"

              CLEANUP_PROFILE=0
              if [[ -z "$PROFILE_DIR" ]]; then
                PROFILE_DIR="$(mktemp -d -t view-server-profile.XXXXXX)"
                CLEANUP_PROFILE=1
              fi

              CHROME_PID=""
              cleanup() {
                if [[ -n "$CHROME_PID" ]]; then
                  kill "$CHROME_PID" 2>/dev/null || true
                  wait "$CHROME_PID" 2>/dev/null || true
                fi
                if [[ "$CLEANUP_PROFILE" -eq 1 && -d "$PROFILE_DIR" ]]; then
                  rm -rf "$PROFILE_DIR"
                fi
              }
              trap cleanup EXIT INT TERM

              "$CHROME_BIN" \
                --remote-debugging-port="$CDP_PORT" \
                --remote-allow-origins='*' \
                --autoplay-policy=no-user-gesture-required \
                --no-first-run \
                --no-default-browser-check \
                --user-data-dir="$PROFILE_DIR" \
                "about:blank" &
              CHROME_PID=$!

              for _ in $(seq 1 20); do
                if curl -fsS "http://127.0.0.1:''${CDP_PORT}/json/version" >/dev/null 2>&1; then
                  break
                fi
                sleep 0.5
              done

              echo "Web UI:       http://''${BIND_ADDR}"
              echo "CDP endpoint: http://127.0.0.1:''${CDP_PORT}"

              view-server --bind "$BIND_ADDR" --cdp-url "http://127.0.0.1:''${CDP_PORT}" "$@"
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
          meta.description = "Launch Chromium with CDP enabled and run view-server for manual testing";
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
