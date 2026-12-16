#!/usr/bin/env python3
"""Starts an MCP server over stdio, lists its tools and optionally calls one.

    scripts/mcp-smoke.py -- dotnet artifacts/mcp/KafkaPilot.McpServer.dll
    scripts/mcp-smoke.py --tool get_cluster_health -- dnx KafkaPilot.McpServer@0.1.0 --yes
    scripts/mcp-smoke.py --tool run_consumer_group_diagnostics --args '{"groupId":"order-processing"}' -- <command>

Exit code is non-zero when the server does not start, lists no tools, writes non-protocol text to stdout, or the
called tool reports an error. Lines before the first protocol message (dnx prints a signature notice when the package
comes from a local folder) are reported and ignored.
"""
import argparse, json, subprocess, sys, threading, time

parser = argparse.ArgumentParser()
parser.add_argument("--tool")
parser.add_argument("--args", default="{}")
parser.add_argument("--timeout", type=int, default=120)
parser.add_argument("command", nargs=argparse.REMAINDER)
opts = parser.parse_args()
command = opts.command[1:] if opts.command[:1] == ["--"] else opts.command
if not command:
    parser.error("give the server command after --")

proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1)
stderr_lines = []
threading.Thread(target=lambda: [stderr_lines.append(line) for line in proc.stderr], daemon=True).start()
started = False


def fail(message):
    print(f"FAIL: {message}\nserver stderr (last lines):\n{''.join(stderr_lines[-15:])}", file=sys.stderr)
    proc.kill()
    sys.exit(1)


def send(message):
    proc.stdin.write(json.dumps(message) + "\n")
    proc.stdin.flush()


def receive(request_id):
    global started
    deadline = time.time() + opts.timeout
    while time.time() < deadline:
        line = proc.stdout.readline()
        if not line:
            fail("the server closed stdout")
        try:
            message = json.loads(line)
        except ValueError:
            if started:
                fail(f"non-protocol text on stdout after start: {line.strip()[:120]}")
            print(f"ignored before start: {line.strip()[:120]}")
            continue
        started = True
        if message.get("id") == request_id:
            return message
    fail(f"no answer to request {request_id} in {opts.timeout}s")


send({"jsonrpc": "2.0", "id": 1, "method": "initialize",
      "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "mcp-smoke", "version": "1"}}})
info = receive(1)["result"]["serverInfo"]
print(f"server: {info['name']} {info['version']}")
send({"jsonrpc": "2.0", "method": "notifications/initialized"})
send({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
tools = receive(2)["result"]["tools"]
print(f"tools: {len(tools)}")
if not tools:
    fail("the server lists no tools")

if opts.tool:
    send({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": opts.tool, "arguments": json.loads(opts.args)}})
    result = receive(3)["result"]
    text = result["content"][0]["text"]
    print(f"{opts.tool}: {text[:1500]}")
    if result.get("isError"):
        fail(f"{opts.tool} reported an error")

proc.stdin.close()
proc.terminate()
print("ok")
