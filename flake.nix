{
  description = "ObsetyNC — self-hosted Obsidian vault sync (hermetic Nix build)";

  # Every input is pinned in flake.lock by content hash.
  # Source, build identity and target system are also derivation inputs.
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-25.11";
    flake-utils.url = "github:numtide/flake-utils";
    fenix = {
      url = "github:nix-community/fenix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    crane.url = "github:ipetkov/crane";
  };

  outputs = { self, nixpkgs, flake-utils, fenix, crane }:
    flake-utils.lib.eachSystem [
      "x86_64-linux"
      "aarch64-linux"
      "x86_64-darwin"
      "aarch64-darwin"
    ] (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        lib  = pkgs.lib;

        # Rust toolchain. `stable` is whatever fenix's stable channel resolved to
        # when `flake.lock` was last updated — so builds are hermetic (same lock
        # → same compiler), and `nix flake update` is the single knob that pulls
        # in a new Rust. Adding the wasm32 target pulls in rust-std for WASM.
        fenixPkgs = fenix.packages.${system};
        rustToolchain = fenixPkgs.combine [
          fenixPkgs.stable.rustc
          fenixPkgs.stable.cargo
          fenixPkgs.stable.clippy
          fenixPkgs.stable.rustfmt
          fenixPkgs.stable.rust-src
          fenixPkgs.targets.wasm32-unknown-unknown.stable.rust-std
        ];

        craneLib = (crane.mkLib pkgs).overrideToolchain rustToolchain;

        # A plugin derivation sees only ./plugin and therefore has no .git or
        # repo-root manifest. Preserve clean/dirty/anonymous provenance rather
        # than making a local Nix build look like a verified release.
        pluginDirtyRevision = if self ? dirtyRev
          then builtins.match "([0-9a-f]{40})-dirty" self.dirtyRev
          else null;
        pluginBuildIdentity = if self ? rev then {
          commit = self.rev;
          sourceState = "clean";
        } else if pluginDirtyRevision != null then {
          commit = builtins.elemAt pluginDirtyRevision 0;
          sourceState = "dirty";
        } else {
          commit = "unknown";
          sourceState = "local-unknown";
        };

        # Source filtered to Cargo-relevant files — keeps build cache stable
        # across plugin edits.
        src = lib.cleanSourceWith {
          src = lib.cleanSource ./.;
          filter = path: type:
            craneLib.filterCargoSources path type
            || lib.hasSuffix "/crates/sync-server/src/admin/dashboard.js" path
            || lib.hasSuffix "/crates/sync-server/src/admin/dashboard.css" path;
        };

        commonArgs = {
          inherit src;
          strictDeps = true;
          pname = "obsetync";
          version = "2.0.2";

          # aws-lc-sys (rustls backend) needs clang + cmake + perl to build.
          nativeBuildInputs = with pkgs; [
            clang
            cmake
            perl
            pkg-config
          ];

          # Use clang as the C compiler everywhere.
          CC = "${pkgs.clang}/bin/clang";
        };

        # Pre-compile every Cargo dep once. Server and WASM both reuse this.
        cargoArtifacts = craneLib.buildDepsOnly commonArgs;

        # ------------------------------------------------------------------
        # Server binary
        # ------------------------------------------------------------------
        sync-server = craneLib.buildPackage (commonArgs // {
          inherit cargoArtifacts;
          pname = "sync-server";
          cargoExtraArgs = "--locked -p sync-server";
          doCheck = false;  # test runs under `nix flake check` instead
          OBSETYNC_BUILD_GIT_COMMIT = pluginBuildIdentity.commit;
          OBSETYNC_BUILD_SOURCE_STATE = pluginBuildIdentity.sourceState;
          OBSETYNC_BUILD_EXPECTED_COMMIT = if pluginBuildIdentity.sourceState == "clean"
            then pluginBuildIdentity.commit else "";
          OBSETYNC_BUILD_REQUIRE_EXPECTED_COMMIT = if pluginBuildIdentity.sourceState == "clean"
            then "1" else "0";
          OBSETYNC_BUILD_REQUIRE_CLEAN = if pluginBuildIdentity.sourceState == "clean"
            then "1" else "0";
          OBSETYNC_BUILD_EXPECTED_VERSION = commonArgs.version;
        });

        # ------------------------------------------------------------------
        # WASM modules — compile a universal scalar fallback and a SIMD fast
        # path, then run wasm-bindgen/wasm-opt over both artifacts.
        # ------------------------------------------------------------------
        sync-core-wasm-raw = craneLib.buildPackage (commonArgs // {
          inherit cargoArtifacts;
          pname = "sync-core-wasm";
          cargoExtraArgs = "--locked -p sync-core --target wasm32-unknown-unknown --features wasm --no-default-features";
          doCheck = false;

          # cargo won't put the .wasm anywhere pretty — grab it by hand.
          installPhaseCommand = ''
            mkdir -p $out/lib
            cp target/wasm32-unknown-unknown/release/sync_core.wasm $out/lib/
          '';
        });

        sync-core-wasm-simd-raw = craneLib.buildPackage (commonArgs // {
          inherit cargoArtifacts;
          pname = "sync-core-wasm-simd";
          cargoExtraArgs = "--locked -p sync-core --target wasm32-unknown-unknown --features wasm-simd --no-default-features";
          RUSTFLAGS = "-C target-feature=+simd128";
          doCheck = false;

          installPhaseCommand = ''
            mkdir -p $out/lib
            cp target/wasm32-unknown-unknown/release/sync_core.wasm $out/lib/
          '';
        });

        sync-core-wasm = pkgs.stdenv.mkDerivation {
          pname   = "sync-core-wasm-bindings";
          version = "2.0.2";

          src = sync-core-wasm-raw;

          nativeBuildInputs = with pkgs; [
            wasm-bindgen-cli
            binaryen
          ];

          buildPhase = ''
            runHook preBuild

            wasm-opt --version \
              | awk '$1 == "wasm-opt" && $2 == "version" && $3 + 0 >= 117 { ok = 1 } END { exit !ok }'

            wasm-bindgen \
              --target web \
              --out-dir bindings \
              --out-name sync_core \
              lib/sync_core.wasm

            wasm-bindgen \
              --target web \
              --out-dir bindings \
              --out-name sync_core_simd \
              ${sync-core-wasm-simd-raw}/lib/sync_core.wasm

            # Match the parser feature policy enforced by build-wasm.sh.
            wasm-opt -O \
              --enable-bulk-memory \
              --enable-nontrapping-float-to-int \
              --enable-sign-ext \
              --enable-mutable-globals \
              --enable-reference-types \
              --disable-simd \
              bindings/sync_core_bg.wasm \
              -o bindings/sync_core_bg.wasm.opt
            mv bindings/sync_core_bg.wasm.opt bindings/sync_core_bg.wasm

            wasm-opt -O \
              --enable-bulk-memory \
              --enable-nontrapping-float-to-int \
              --enable-sign-ext \
              --enable-mutable-globals \
              --enable-reference-types \
              --enable-simd \
              bindings/sync_core_simd_bg.wasm \
              -o bindings/sync_core_simd_bg.wasm.opt
            mv bindings/sync_core_simd_bg.wasm.opt bindings/sync_core_simd_bg.wasm

            runHook postBuild
          '';

          installPhase = ''
            mkdir -p $out
            cp -r bindings/. $out/
          '';
        };

        # ------------------------------------------------------------------
        # Plugin bundle — esbuild produces main.js, we ship it alongside
        # manifest.json and the WASM bindings.
        # ------------------------------------------------------------------
        plugin = pkgs.buildNpmPackage {
          pname   = "obsetync-plugin";
          version = "2.0.2";
          src     = ./plugin;

          npmDepsHash = "sha256-JclDA25LMKiMfvL/ih8hnkeZlWzS34wB1ZOKiGoYAbY=";
          OBSETYNC_BUILD_GIT_COMMIT = pluginBuildIdentity.commit;
          OBSETYNC_BUILD_SOURCE_STATE = pluginBuildIdentity.sourceState;
          OBSETYNC_BUILD_ALLOW_LOCAL_UNKNOWN = "1";
          OBSETYNC_BUILD_EXPECTED_COMMIT = if pluginBuildIdentity.sourceState == "clean"
            then pluginBuildIdentity.commit else "";
          OBSETYNC_BUILD_REQUIRE_EXPECTED_COMMIT = if pluginBuildIdentity.sourceState == "clean"
            then "1" else "0";
          OBSETYNC_BUILD_REQUIRE_CLEAN = if pluginBuildIdentity.sourceState == "clean"
            then "1" else "0";
          OBSETYNC_BUILD_EXPECTED_VERSION = "2.0.2";

          # Inject the WASM bindings before esbuild runs.
          preBuild = ''
            mkdir -p wasm
            cp -r ${sync-core-wasm}/. wasm/
          '';

          buildPhase = ''
            runHook preBuild
            node esbuild.config.mjs production
            runHook postBuild
          '';

          installPhase = ''
            runHook preInstall
            mkdir -p $out
            cp main.js manifest.json styles.css $out/
            cp \
              wasm/sync_core.js \
              wasm/sync_core_bg.wasm \
              wasm/sync_core_simd.js \
              wasm/sync_core_simd_bg.wasm \
              $out/
            runHook postInstall
          '';

          # We don't need to install anything into node_modules at runtime.
          dontNpmInstall = true;
        };

        # ------------------------------------------------------------------
        # Docker image built entirely by Nix — no Dockerfile involved.
        # Source identity, locked dependencies and target system determine the image.
        # Only Linux systems can produce Linux images directly; on macOS use
        # `nix build .#dockerImage --system x86_64-linux` with a remote builder.
        # ------------------------------------------------------------------
        dockerImage = pkgs.dockerTools.buildLayeredImage {
          name = "obsetync-server";
          tag  = "nix";

          # Fixed creation date so the image hash is stable across rebuilds.
          created = "1970-01-01T00:00:00Z";

          contents = [
            pkgs.dockerTools.caCertificates  # /etc/ssl/certs for rustls
            sync-server                       # the binary at /bin/sync-server
          ];

          # Docker resolves passwd/group before every healthcheck exec. The
          # fakeNss files are absolute nix-store symlinks, which recent runc
          # rejects during that lookup as "path escapes from parent". Keep
          # regular NSS files in the image's own layer instead.
          extraCommands = ''
            mkdir -p etc
            printf 'root:x:0:0:root:/root:/sbin/nologin\nnobody:x:65534:65534:nobody:/nonexistent:/sbin/nologin\n' > etc/passwd
            printf 'root:x:0:\nnogroup:x:65534:\n' > etc/group
          '';

          # Docker copies this directory's ownership into fresh volumes.
          fakeRootCommands = ''
            mkdir -m 0700 data
            chown 65534:65534 data
          '';

          config = {
            Entrypoint   = [ "${sync-server}/bin/sync-server" ];
            Cmd          = [ "run" "--data-dir" "/data" ];
            # PATH so the compose healthcheck can run `sync-server
            # healthcheck` without hardcoding a nix-store path (the
            # Dockerfile image serves the same probe from /usr/local/bin).
            Env          = [ "PATH=${sync-server}/bin" ];
            ExposedPorts = {
              "27182/tcp" = {};
              "27183/tcp" = {};
            };
            Volumes    = { "/data" = {}; };
            User       = "65534:65534";
            WorkingDir = "/";
            Labels     = {
              "org.opencontainers.image.title"       = "obsetync-server";
              "org.opencontainers.image.description" = "Self-hosted Obsidian vault sync server";
              "org.opencontainers.image.version"     = commonArgs.version;
              "org.opencontainers.image.revision"    = pluginBuildIdentity.commit;
              "org.opencontainers.image.source-state" = pluginBuildIdentity.sourceState;
              "org.opencontainers.image.obsetync-protocol" =
                "api-v1;transport-v3;tree-v1-v2;ws-data-v1-v2;root-outcome-v1";
            };
          };
        };

      in {
        packages = {
          server      = sync-server;
          wasm        = sync-core-wasm;
          plugin      = plugin;
          dockerImage = dockerImage;
          default     = sync-server;
        };

        # `nix flake check` runs the test suite across the workspace.
        checks = {
          inherit sync-server plugin sync-core-wasm;

          sync-tests = craneLib.cargoTest (commonArgs // {
            inherit cargoArtifacts;
            pname = "sync-tests";
            # The Rust test harness unwinds, even when the shipped binary aborts.
            CARGO_PROFILE_RELEASE_PANIC = "unwind";
            cargoExtraArgs = "--locked --workspace";
          });
        };

        # `nix run .#server -- run --data-dir /data`
        apps.server = {
          type = "app";
          program = "${sync-server}/bin/sync-server";
        };

        # `nix develop` — shell with the full toolchain.
        devShells.default = craneLib.devShell {
          packages = with pkgs; [
            rustToolchain
            nodejs_20
            wasm-bindgen-cli
            wasm-pack
            binaryen
            just
            clang
            cmake
            pkg-config
          ];

          CC = "clang";
        };
      });
}
