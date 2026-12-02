# Security Policy

## Supported Versions

Security fixes land on the latest minor release only.

| Version | Supported |
|---|---|
| 0.5.x | :white_check_mark: |
| < 0.5 | :x: |

> `0.5.0` is a public beta. Authentication is **off by default**: optional
> scoped bearer tokens and OIDC protect the HTTP port (`8080`) when enabled, but
> OTLP gRPC (`4317`) has no token layer. Do not expose either port to an
> untrusted network without a private listener or a proxy. See
> [docs/operations/security.md](docs/operations/security.md) and
> [known issues](docs/operations/known-issues.md).

`unsafe_code` is forbidden workspace-wide, including the `parqtel-mcp-core` and
`parqtel-mcp-parqtel` crates, which inherit the workspace lint table.

## Reporting a Vulnerability

If you discover a security vulnerability, please report it responsibly:

1. **Do NOT** open a public GitHub issue.
2. Email **security@parqtel.com** with:
   - Description of the vulnerability
   - Steps to reproduce
   - Potential impact
3. You will receive acknowledgment within 48 hours.
4. We will work with you to understand and address the issue before public disclosure.

## Scope

This policy applies to the `parqtel-oss` repository and all crates within it.
