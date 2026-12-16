#!/usr/bin/env bash
# Builds the Claude Desktop extension (.mcpb) for one platform, self-contained (no .NET install needed):
#   scripts/pack-mcpb.sh osx-arm64     # also: osx-x64, linux-x64, win-x64
# Output: artifacts/mcpb/kafkapilot-<version>-<rid>.mcpb
set -euo pipefail
cd "$(dirname "$0")/.."

rid="${1:?usage: scripts/pack-mcpb.sh <osx-arm64|osx-x64|linux-x64|win-x64>}"
case "$rid" in
  osx-*) platform=darwin ;;
  linux-*) platform=linux ;;
  win-*) platform=win32 ;;
  *) echo "unsupported runtime identifier: $rid" >&2; exit 1 ;;
esac

version="$(dotnet msbuild src/KafkaPilot.McpServer -getProperty:Version | tr -d '[:space:]')"
stage="artifacts/mcpb/$rid"
rm -rf "$stage"
mkdir -p "$stage"

dotnet publish src/KafkaPilot.McpServer -c Release -r "$rid" --self-contained -o "$stage/server"
sed -e "s/__VERSION__/$version/" -e "s/__PLATFORM__/$platform/" deploy/mcpb/manifest.json > "$stage/manifest.json"

mcpb="npx --yes @anthropic-ai/mcpb@2.1.2"
$mcpb validate "$stage/manifest.json"
$mcpb pack "$stage" "artifacts/mcpb/kafkapilot-$version-$rid.mcpb"
