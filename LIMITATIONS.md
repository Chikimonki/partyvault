## L-001: GLEIF lookup is a stub — returns hardcoded ACTIVE for any input

**Observed:** 2026-12-10

`api/gleif_lookup.lua` `lookup(lei)` returns
`{status="ACTIVE", legal_name="Example Entity"}` for any input when
`enabled=true`. No HTTP request is made; `base_url` is unused. A
nonexistent LEI, a malformed string, and `nil` all return `ACTIVE`.

**Impact:** Online-mode LEI validation does not validate. Offline mode
correctly returns `{status="OFFLINE"}`, but the README's LEI claim
implies real GLEIF verification.

**Proposed fix:** implement the HTTP GET against
`https://api.gleif.org/api/v1/lei-records/{lei}`, parse `data.attributes`,
return `status="NOT_FOUND"` for 404, `status="ERROR"` for network
failure. Until then, remove "GLEIF" from the online-mode description
or mark the feature as `stub`.

**Status:** Open (critical for compliance use).


## L-002: eIDAS credential signing is a stub

**Observed:** 2026-12-10

`api/eidas_credentials.lua`:
- `signature = "eidas_signature_" .. lei` — string, not a signature
- `local expires = os.time() >= os.time()` — always true, expiry never checked
- `eidas_compliant = true` — hardcoded, no conformance verification

**Impact:** Credentials issued by this path are not cryptographically
verifiable and do not attest eIDAS compliance. They are demo artifacts.

**Proposed fix:** if `api/eidas_production.lua` contains the real
implementation, wire it in and mark the stub as demo-only. If not,
remove "eIDAS" from the compliance claim until the real signing path
exists.

**Status:** Open (critical for regulatory claim).







## L-005: Zig 0.13 required; system Zig 0.14 fails to compile `zig/src/main.zig`

**Observed:** 2026-12-10. `zig build` with Zig 0.14 fails at
`std/start.zig:468` with a compilation error. The project's README
pins Zig 0.13.

**Impact:** a fresh clone on a system with only Zig 0.14 cannot
build the crypto binary. The Ed25519 keystore and BLAKE3
fingerprinting therefore cannot be exercised without installing
0.13 explicitly.

**Workaround:** install Zig 0.13.0 from the official tarball to
`/opt/zig-0.13` and invoke `/opt/zig-0.13/zig build` directly.
Do not rely on the system `zig`.

**Proposed fix:** either update the source to 0.14 compatibility
(the likely breakpoint is `build.zig` using `b.path()` vs `.path()`,
and std API changes), or add a `zig-version` check to `setup.sh`
that fails loudly with the install instructions above.

**Status:** Open (environment, not a code defect).
