{
  description = "mule: Durable remote SSH jobs, files and agent tools.";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
    }:
    let
      cargoToml = builtins.fromTOML (builtins.readFile ./Cargo.toml);
      msrv = cargoToml.package.rust-version;

      mule-package =
        {
          lib,
          rustPlatform,
        }:
        rustPlatform.buildRustPackage {
          pname = "mule";
          version = cargoToml.package.version;

          src = lib.fileset.toSource {
            root = ./.;
            fileset = lib.fileset.unions [
              ./src
              ./tests
              ./Cargo.toml
              ./Cargo.lock
              ./README.md
              ./SPEC.md
              ./LICENSE
              ./CHANGELOG.md
            ];
          };

          cargoLock = {
            lockFile = ./Cargo.lock;
          };

          strictDeps = true;

          # Integration tests check ancestor ownership up to `/` (uid 65534 in
          # the Nix sandbox) and spawn tmux/sshd; run unit tests here and the
          # full suite via `nix develop -c cargo test --locked`.
          cargoTestFlags = [ "--lib" ];

          preCheck = ''
            export HOME="$(mktemp -d)"
            export XDG_STATE_HOME="$(mktemp -d)"
            export XDG_CONFIG_HOME="$(mktemp -d)"
          '';

          meta = {
            description = "Durable remote SSH jobs, files and agent tools";
            homepage = "https://github.com/mu-crew/mule";
            license = lib.licenses.mit;
            mainProgram = "mule";
            platforms = lib.platforms.unix;
          };
        };

      inherit (nixpkgs) lib;
      systems = lib.systems.flakeExposed;
      forAllSystems = lib.genAttrs systems;
      nixpkgsFor = forAllSystems (system: nixpkgs.legacyPackages.${system});
    in
    {
      checks = forAllSystems (system: {
        inherit (self.packages.${system}) mule-debug;
      });

      devShells = forAllSystems (
        system:
        let
          pkgs = nixpkgsFor.${system};
          msrvRust = (pkgs.extend rust-overlay.overlays.default).rust-bin.stable."${msrv}.0".minimal;
        in
        {
          default = pkgs.mkShell {
            packages = [
              pkgs.rustc
              pkgs.cargo
              pkgs.clippy
              pkgs.rustfmt
              pkgs.git
              pkgs.tmux
              pkgs.zsh
              pkgs.ripgrep
              pkgs.fd
              pkgs.nodejs_24
            ]
            ++ lib.optional pkgs.stdenv.hostPlatform.isLinux pkgs.procps;
          };
          msrv = pkgs.mkShell {
            packages = [
              msrvRust
              pkgs.git
            ];
          };
        }
      );

      formatter = forAllSystems (system: nixpkgsFor.${system}.nixfmt);

      packages = forAllSystems (
        system:
        let
          mule = nixpkgsFor.${system}.callPackage mule-package { };
        in
        {
          inherit mule;
          mule-debug = mule.overrideAttrs (
            newAttrs: oldAttrs: {
              pname = oldAttrs.pname + "-debug";
              cargoBuildType = "debug";
              cargoCheckType = newAttrs.cargoBuildType;
              dontStrip = true;
            }
          );
          default = mule;
        }
      );

      overlays.default = final: _: {
        mule = final.callPackage mule-package { };
      };
    };
}
