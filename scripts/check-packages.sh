#!/usr/bin/env bash
# Builds the NuGet MCP package and the Claude Desktop extension for this machine, then starts each one over MCP stdio.
# Needs the .NET SDK, Python 3 and Node (for the pinned mcpb CLI). No Kafka: listing tools does not touch a cluster.
set -euo pipefail
cd "$(dirname "$0")/.."

version="$(dotnet msbuild src/KafkaPilot.McpServer -getProperty:Version | tr -d '[:space:]')"
out=artifacts/nupkg
rm -rf "$out"
dotnet pack src/KafkaPilot.McpServer -c Release -o "$out"
listing="$(unzip -l "$out/KafkaPilot.McpServer.$version.nupkg")"
grep -q '\.mcp/server\.json' <<< "$listing" || { echo "the package has no .mcp/server.json" >&2; exit 1; }

python3 - "$version" <<'PY'
import json, sys
server = json.load(open("src/KafkaPilot.McpServer/.mcp/server.json"))
version = sys.argv[1]
if server["version"] != version or server["packages"][0]["version"] != version:
    sys.exit(f".mcp/server.json says {server['version']} / {server['packages'][0]['version']}, the project says {version}")
plugin = json.load(open("plugins/kafkapilot/.claude-plugin/plugin.json"))
pinned = json.load(open("plugins/kafkapilot/.mcp.json"))["kafkapilot"]["args"][0]
if plugin["version"] != version or pinned != f"KafkaPilot.McpServer@{version}":
    sys.exit(f"the Claude Code plugin says {plugin['version']} and starts {pinned}, the project says {version}")
PY

# Own package cache, so the run neither reads nor leaves a copy of this version in ~/.nuget/packages.
cache="$(mktemp -d)"
trap 'rm -rf "$cache"' EXIT
NUGET_PACKAGES="$cache" python3 scripts/mcp-smoke.py -- dnx "KafkaPilot.McpServer@$version" --source "$PWD/$out" --yes

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) rid=osx-arm64 ;;
  Darwin-x86_64) rid=osx-x64 ;;
  Linux-x86_64) rid=linux-x64 ;;
  *) echo "no extension check for this machine"; exit 0 ;;
esac
./scripts/pack-mcpb.sh "$rid"
unpacked="$cache/mcpb"
npx --yes @anthropic-ai/mcpb@2.1.2 unpack "artifacts/mcpb/kafkapilot-$version-$rid.mcpb" "$unpacked"
python3 scripts/mcp-smoke.py -- "$unpacked/server/KafkaPilot.McpServer"
