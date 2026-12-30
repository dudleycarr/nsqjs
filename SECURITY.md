# Security Policy

## Supported Versions

| Version | Supported |
| :--- | :--- |
| `1.x` | Yes |
| `0.x` | No |

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities privately via GitHub Security Advisories:
`https://github.com/dudleycarr/nsqjs/security/advisories/new`

Include:
- Affected version and runtime (Node.js / Bun / Deno version)
- Minimal reproduction steps or proof-of-concept
- Expected vs actual security impact

We will acknowledge reports within 72 hours and coordinate a fix and disclosure timeline.

## Built-in Hardening

- **Fail-closed TLS:** `tls: true` (or `TlsOptions`) defaults to `TLSv1.2+` with `rejectUnauthorized: true` and rejects connections if `nsqd` does not negotiate `tls_v1`.
- **Decompression & frame bounds:** `FrameParser` enforces `maxMsgSize` and buffer caps, and the pure-TS Snappy codec validates uncompressed/chunk sizes before allocating buffers.
- **Protocol & discovery hardening:** Message IDs are validated against control/whitespace characters, `IDENTIFY` server parameters are range-checked, `nsqlookupd` requests block HTTP redirects, `allowNsqdAddress` supports SSRF allowlisting, `requireHttpsLookupdAuth` can enforce HTTPS for lookupd Bearer tokens, and `authSecret` is non-enumerable on resolved configs and omitted from `inspect()` snapshots.
