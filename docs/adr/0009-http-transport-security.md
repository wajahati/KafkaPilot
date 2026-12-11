# 9. The HTTP transport is authenticated, loopback-bound and fails closed

Status: accepted

**Context.** An MCP server can read cluster metadata and, when enabled, message content. Over stdio it is protected by
the operating system: only the process that launched it can talk to it. Over HTTP anything that can reach the port can.
Local HTTP servers are also reachable from web pages through DNS rebinding unless the `Host` and `Origin` headers are checked.

**Decision.** The HTTP transport is the same executable, selected by configuration, and:
- needs at least one API key, otherwise it refuses to start;
- stores only SHA-256 hashes of keys (they are 256 random bits, so an unsalted hash is enough) and compares in constant time;
- lets each key be limited to some tool categories, which can only narrow the global policy;
- listens on loopback by default and refuses plain HTTP on any other address unless explicitly allowed behind a TLS proxy;
- accepts only configured `Host` values and refuses any request with an `Origin` header that is not allowed;
- uses stateless MCP sessions, so there is no session state to hijack and nothing to expire;
- keeps `/health` open but empty, and rate-limits and audits per caller.

**Consequences.** Static keys are simple and auditable but not rotated automatically; OAuth is on the roadmap. TLS is the
operator's responsibility (a proxy, or Kestrel certificates). Browser-based MCP clients need their origin allow-listed.
