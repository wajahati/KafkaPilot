# Security policy

## Reporting a vulnerability

Please do not open a public issue. Use GitHub's private report form: open the repository's **Security** tab and choose
**Report a vulnerability**. Include what you found, how to reproduce it, and which version or commit.

You will get an acknowledgement as soon as the maintainer sees it, normally within a week. Please allow a reasonable time
to fix the problem before you disclose it; the report thread is where the timeline is agreed.

## What counts

KafkaPilot sits between an AI agent and a Kafka cluster, so the interesting problems are:

- Bypassing the HTTP transport's authentication, `Host` or `Origin` checks, key categories or rate limits.
- Running a write or destructive tool without a matching human approval, or reusing, forging or widening an approval.
- Reading messages from topics that are not on the allow-list, or getting past bounds and redaction.
- Credentials or message content appearing in logs, errors, tool results, reports or the database.
- SQL, argument or prompt injection through a tool argument or a Kafka resource name.
- Anything that makes a read-only tool change Kafka state.

Not a vulnerability by itself: the lab's plaintext listeners and default passwords (the [lab guide](docs/lab.md) says it is
not for production), or findings that depend on running the server with its safeguards turned off.

## Supported versions

Only the latest release gets fixes while the project is below 1.0.

## How the server is meant to be run

[`docs/security.md`](docs/security.md) lists what is enforced, what is not, and the permissions each tool needs on a
secured cluster. It is written to be accurate, not reassuring; read it before you expose the HTTP transport.
