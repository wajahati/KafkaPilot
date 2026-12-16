# KafkaPilot plugin for Claude Code

Adds the [KafkaPilot](https://github.com/wajahati/KafkaPilot) MCP server to Claude Code: 32 tools, 8 resources and 7
prompts for investigating Apache Kafka problems with evidence. The plugin contains no code of its own. It starts the
server from its NuGet package with `dnx`, which ships with the .NET 10 SDK.

```text
/plugin marketplace add wajahati/KafkaPilot
/plugin install kafkapilot@kafkapilot
```

Claude Code asks for the Kafka bootstrap servers when the plugin is enabled. The PostgreSQL connection string (lag
history), the Prometheus URL (application and broker metrics) and the topics whose messages Claude may read are
optional; without them the matching evidence is reported as a gap, not as zero. Change them any time in `/config`.

Then ask *"Run diagnostics for the order-processing consumer group."* The prompts show up as `/mcp__plugin_kafkapilot_kafkapilot__...` commands. Check the
server with `/mcp`.

## Good to know

- **Needs the .NET 10 SDK** (for `dnx`). If Claude Code cannot find `dnx`, install the SDK and restart.
- **The package is not on nuget.org yet**, so today the plugin works only with a folder or feed that holds it: build one
  with `dotnet pack src/KafkaPilot.McpServer -c Release -o <folder>` and set "NuGet feed or folder" to that folder.
  See [packaging](../../docs/packaging.md).
- Secured clusters (SASL, TLS) are not covered by the form. Add the server yourself with `claude mcp add` and the
  `KafkaPilot__Kafka__Properties__*` settings from the [README](../../README.md#configuration).
- Read-only by default. Writes and message access are off until you enable them; see the
  [security guide](../../docs/security.md).
- This plugin's version matches the package it starts. Apache-2.0.
