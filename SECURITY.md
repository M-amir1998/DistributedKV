# Security policy

DistributedKV is an **educational** distributed key-value store. It is not
hardened for Internet exposure, multi-tenant isolation or Byzantine peers.

## Supported versions

Only the `main` branch receives fixes. There is no released, supported
production version.

## Reporting a vulnerability

Please open a private security advisory on the GitHub repository
(`Security` tab → `Report a vulnerability`). Do not open a public issue for
undisclosed vulnerabilities. Include the commit SHA, the configuration used and
a minimal reproduction. Never include real credentials or private data.

## Threat model (summary)

* Peers are configured statically and trusted; optional mTLS authenticates
  them. Authentication is not Byzantine fault tolerance.
* Clients are assumed to be local/trusted unless authentication is enabled.
* All binary inputs (network messages, WAL, SSTables, manifests, snapshots)
  are treated as untrusted: lengths are validated before allocation and
  checksums are verified. CRC32C detects accidental corruption; it is **not**
  an authentication mechanism.
* Listeners bind to loopback by default. Fault injection and profiling are
  disabled outside explicit local test profiles.

The detailed threat model lives in `docs/operations/SECURITY_MODEL.md`.
