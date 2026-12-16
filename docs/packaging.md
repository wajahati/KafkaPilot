# Packaging and releases

For maintainers. Users: see "Install" in the [README](../README.md).

KafkaPilot is one server, shipped four ways, plus a Claude Code plugin that starts the NuGet package. All of them start the same `KafkaPilot.McpServer` over stdio.

| Artifact | Built by | Needs on the user's machine |
|---|---|---|
| NuGet MCP package (`KafkaPilot.McpServer`) | `dotnet pack src/KafkaPilot.McpServer -c Release -o artifacts/nupkg` | .NET 10 SDK (it ships `dnx`) |
| Claude Desktop extension (`.mcpb`), one per platform | `scripts/pack-mcpb.sh <rid>` with `osx-arm64`, `osx-x64`, `linux-x64` or `win-x64` | nothing: the .NET runtime is inside |
| Docker image | `docker build --build-arg PROJECT=KafkaPilot.McpServer -t kafkapilot-mcp .` | Docker |
| Claude Code plugin (`plugins/kafkapilot`, listed by `.claude-plugin/marketplace.json`) | nothing to build; `claude plugin validate plugins/kafkapilot` and `claude plugin validate .` | .NET 10 SDK, and the NuGet package |
| Published folder | `dotnet publish src/KafkaPilot.McpServer -c Release -o artifacts/mcp` | .NET 10 runtime |

## How each one is put together

- **NuGet.** The project sets `PackAsTool` and `PackageType` `McpServer`, so the package is both a .NET tool and an MCP
  server. `src/KafkaPilot.McpServer/.mcp/server.json` is packed into `/.mcp/` and tells nuget.org and MCP clients which
  environment variables the server reads. It is checked against the schema at
  `https://static.modelcontextprotocol.io/schemas/2025-12-11/server.schema.json` (for example, its `description` may not
  exceed 100 characters). The package is framework-dependent and about 48 MB, mostly the native Kafka client for every
  platform.
- **Claude Desktop extension.** `deploy/mcpb/manifest.json` is the manifest (spec 0.3). The script publishes a
  self-contained build, fills in the version and platform, validates the manifest and packs everything with the official
  `mcpb` CLI, pinned in the script. The form Claude Desktop shows on install comes from `user_config`; each value
  becomes one of the server's environment variables. A bundle is about 50 MB.
- **Claude Code plugin.** `plugins/kafkapilot` has a manifest with `userConfig` (the form Claude Code shows when the plugin is
  enabled; each value is substituted into `.mcp.json` as `${user_config.KEY}`) and a `.mcp.json` that runs
  `dnx KafkaPilot.McpServer@<version> --source <feed> --yes`. The repository root is the marketplace, so
  `/plugin marketplace add wajahati/KafkaPilot` finds it. The plugin has no server code, so it cannot drift from the
  package except in version, which `scripts/check-packages.sh` checks. The official
  [claude-plugins-official](https://github.com/anthropics/claude-plugins-official) repository no longer takes third-party
  pull requests; plugins are submitted at claude.ai/directory/manage, which needs a public repository and an icon (a
  square PNG, 512 to 2048 px; `claude plugin validate --profile directory` reports what else is missing).
- **Docker.** One `Dockerfile` builds every host; `PROJECT` picks which. Run it with `docker run -i --rm` so stdin stays open.

## Checks

`scripts/check-packages.sh` builds the NuGet package and the extension for the current machine, confirms
`server.json` has the same version as the project, then starts each one over MCP stdio with `scripts/mcp-smoke.py`
(initialize and list tools; no Kafka needed). The `packages` job in CI runs it on Linux and does the same for the Docker
image. Run it before changing anything under `src/KafkaPilot.McpServer/.mcp`, `deploy/mcpb` or the Dockerfile.

`scripts/mcp-smoke.py` is also the quickest way to try a build: add `--tool get_cluster_health` to call a tool.

## What has and has not been verified

| Verified by running it | Not verified |
|---|---|
| `dnx` from a local package folder, driven by Claude Code (a real tool call returned cluster health) | Publishing to nuget.org: not done. The package id is free at the time of writing, but see the name question in the [roadmap](roadmap.md) |
| The extension's binary from an unpacked `osx-arm64` bundle, with the environment the manifest produces, including empty optional values | Installing the extension in Claude Desktop itself, and the `osx-x64`, `linux-x64` and `win-x64` bundles beyond `mcpb validate` and the CI start-up check on `linux-x64` |
| The plugin, from a local checkout: marketplace add, install, configure, then a tool call from Claude Code (it was uninstalled afterwards) | Adding the marketplace from GitHub (the repository is private), and a directory submission |
| The Docker image, inside the lab network and with no Kafka at all | Submitting to the MCP registry; `server.json` is valid against its schema |

`dnx` prints `Skipping NuGet package signature verification.` on stdout when the package comes from a local folder. Claude
Code ignores the line. A client that does not should use the published folder or the Docker image.

## Releasing

Nothing has been released. When the name question is settled and the repository is public:

1. Set the version in `src/KafkaPilot.McpServer/KafkaPilot.McpServer.csproj` and in `.mcp/server.json` (the check fails
   if they differ). Move the `Unreleased` entries in [`CHANGELOG.md`](../CHANGELOG.md) under the version and date.
2. Run `scripts/check-packages.sh`, and install one extension by hand in Claude Desktop.
3. Tag `vX.Y.Z` and push the tag. The `Release packages` workflow builds the NuGet package and all four extensions and
   opens a **draft** release with them attached. It does not publish anywhere else.
4. Review the draft, then publish it. To publish to NuGet, push the `.nupkg` yourself with
   `dotnet nuget push artifacts/nupkg/*.nupkg --source https://api.nuget.org/v3/index.json --api-key <key>`.
