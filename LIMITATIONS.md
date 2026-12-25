# PartyVault — Limitations and Known Boundaries

> **This file wins.** Any claim in `README.md` that conflicts with an
> entry here is wrong. Read this before quoting any number or capability
> from the repository.

- **Version reviewed:** 8.1 (v9.0 commits are earlier in history and were not the working version at time of review)
- **Last reviewed:** 2026-12-16
- **Scope:** cryptographic identity (LEI/GLEIF, Ed25519/BLAKE3), multi-tenant isolation, test reproducibility, regulatory boundaries, verification paths, repository history

**Status key:**

- **Open** — known gap, no fix yet
- **Mitigated** — workaround documented
- **Resolved** — fixed and verified

Every **Open** entry names a reproducible observation, not a guess. Where a claim has not been independently verified, it says so.

---

## 1. Cryptographic identity

### L-001: GLEIF lookup was a stub — RESOLVED

**Originally observed:** 2026-12-10

`api/gleif_lookup.lua` returned `{status="ACTIVE", legal_name="Example Entity"}` for any input. No HTTP request was made. A nonexistent LEI, a malformed string, and `nil` all returned `ACTIVE`.

**Fix (2026-12-10).**

1. **Offline mode performs real ISO 17442 validation** — mod-97-10 checksum over the 20-character LEI. Wrong length, invalid characters, and checksum failures rejected. Air-gapped safe.
2. **Online mode makes a real HTTP GET** via `curl`, parses the JSON response, returns the real legal name and registration status. Network failure returns `NOT_FOUND` or `ERROR`, never `ACTIVE`.

**Verification (2026-12-10).**

| Input | Mode | Result |
| :--- | :--- | :--- |
| `5299000J2N45DDNE4Y28` | offline | `OFFLINE`, format valid |
| `12345` | offline | `OFFLINE`, format invalid (length 5) |
| `5299000J2N45DDNE4Y29` | offline | format invalid (checksum) |
| `5299000J2N45DDNE4Y28` | online | real legal name: Herausgebergemeinschaft Wertpapier-Mitteilungen Keppler, Lehmann GmbH & Co. KG |
| `00000000000000000000` | online | `INVALID_FORMAT` (checksum) |

**Status:** Resolved 2026-12-10.

---

### L-002: "eIDAS" is a historical name; the mechanism is Ed25519 — RESOLVED (SCOPE)

**Originally observed:** 2026-12-10

The file `lua/eidas_credentials.lua` performs real Ed25519 sign/verify via the Zig binary (see L-003). Its own header states: *"Standard Ed25519 (RFC 8032) — NOT an eIDAS qualified signature. The name is historical."*

**What PartyVault does:**

- Signs and verifies party attestations with Ed25519 (RFC 8032).
- The signing/verification layer can accept a QTSP-issued certificate in place of a self-generated keypair.

**What PartyVault does not do:**

- An eIDAS **Qualified Electronic Signature (QES)** — that requires a Qualified Trust Service Provider (QTSP) certificate from an EU supervisory body. Certification, not code.
- eIDAS **signature validation** (PAdES, CAdES, XAdES, ASiC, JAdES) — DSS validates those; PartyVault's raw Ed25519 attestations are not in that family and will not pass DSS validation.

**If you need eIDAS signature validation or creation:**

- **Testing / non-sensitive material only:** EU DSS Demonstration WebApp — https://ec.europa.eu/digital-building-blocks/DSS/webapp-demo/validation. Transmits files to European Commission infrastructure (breaks the air-gap); dummy timestamp; self-signed certificate; explicitly not for production, no liability.
- **Production, air-gapped:** embed the DSS Java library (v6.5.1+, Java 8+, LGPL 2.1 — commercial use permitted) from Maven Central or https://github.com/esig/dss. Local embedding keeps the air-gap intact.

**Proposed fix:** rename `lua/eidas_credentials.lua` to `lua/attestation.lua` (updating the one `require` in `tests/test_attestation.lua`); or keep the name and ensure the README says "Ed25519 attestation, not an eIDAS QES" wherever eIDAS is mentioned.

**Status:** Resolved 2026-12-16 (scope documented; rename optional).

---

### L-003: Ed25519 signature verification — RESOLVED

**Originally observed:** 2026-12-10 — no `Ed25519.verify` call existed in the Zig source; signing was write-only.

**Resolved 2026-12-14:**

- `zig/src/main.zig` — `keygen` persists SEED + PUBLIC to `output/keypair.txt` (0600); `sign` and `verify` subcommands use `std.crypto.sign.Ed25519`.
- `lua/eidas_credentials.lua` — Lua binding via `io.popen` to `partyvault-crypto sign|verify`. Exposes `sign`, `verify`, `sign_party`, `public_key`.
- `lua/fleet.lua` — `Fleet.attest_party` / `Fleet.verify_attestation` sign the fleet-level conclusion (`FLEET_ATTEST|v=1|lei=...|name=...|verified_by=...|ts=...`).
- Tests: `tests/test_attestation.lua` (module roundtrip) and `tests/test_fleet_attestation.lua` (fleet-level) both PASS — roundtrip, tamper rejection, determinism.

**Independent verification (2026-12-14):** signature `be95b2f2…` over message `LEI|5493001KJTIIGC8Y1R12|Herausgebergemeinschaft` with public key `8d5e79f7…` accepted by Python `cryptography` library (`Ed25519PublicKey.verify`). Valid RFC 8032 signature — not a project-internal convention.

**Remaining caveat:** this is standard RFC 8032 Ed25519, NOT an eIDAS qualified signature (see L-002).

**Status:** Resolved 2026-12-14.

---

## 2. Repository and test reproducibility

### L-004: "21 PASS" badge is not reproducible from the public repository — OPEN

**Observed:** 2026-12-10

The GitHub clone at `github.com/Chikimonki/partyvault` contains `tests/partyvault_tests_v6.0.lua`, which fails to parse (`unfinished string near`). The working test suite is `partyvault_tests_v6.0.sh`, which exists only in a local copy (`/mnt/d/AGame/Jobs/clear_fin/partyvault/tests/`), not in the public repository.

The commit `02e4e43` whose message says "21 PASS / 0 FAIL / 0 KNOWN-FAIL — ARCHIVE-READY" changed **one file**: `output/ingestion_report.txt` (1 insertion, 1 deletion). It did not change a test file.

**Impact:** A fresh clone cannot run the test suite that produces the 21 PASS claim. The badge is unverifiable from outside.

**Proposed fix:** push `partyvault_tests_v6.0.sh` (and any other missing test files) to the public repository, fix or remove the broken `.lua` version, and state in the README which exact file produces the 21 PASS count.

**Status:** Open.

---

### L-005: Zig 0.13 required; system Zig 0.14 fails to compile — MITIGATED

**Observed:** 2026-12-10

`zig build` with Zig 0.14.1 fails at `std/start.zig:468` with a compilation error. Zig 0.13.0 builds `zig/src/main.zig` successfully when invoked explicitly (`/opt/zig-0.13/zig build`).

**Impact:** A fresh clone on a system with only Zig 0.14 cannot build the crypto binary. The Ed25519 keystore and BLAKE3 fingerprinting cannot be exercised without installing 0.13 explicitly.

**Workaround:** install Zig 0.13.0 from the official tarball to `/opt/zig-0.13` and invoke `/opt/zig-0.13/zig build` directly. Do not rely on the system `zig`.

**Proposed fix:** either update the source to 0.14 compatibility (likely breakpoints: `build.zig` `b.path()` vs `.path()`, and std API changes), or add a Zig-version check to `setup.sh` that fails loudly with the install instructions above.

**Status:** Mitigated 2026-12-10.

---

### L-006: Some counted "tests" are print statements, not assertions — OPEN

**Observed:** 2026-12-10

`partyvault_tests_v6.0.sh` "Test 4: The Complete Workflow" is a `print("""...""")` block describing what PartyVault does. It contains no assertions and cannot fail. It is counted in the 21 PASS total.

By contrast, "Test 3: Fleet Deep Dive" registers five real LEIs (Clearstream, Euroclear, BNY Mellon, Deutsche Bank, Goldman Sachs) and calls `Fleet.status()` — that is a genuine test.

**Impact:** The 21 PASS figure overstates verified behaviour. Assertions and manifesto blocks are counted identically. The true number of behavioural assertions is lower than 21 and has not yet been counted.

**Proposed fix:** separate "tests" (assertions) from "demonstrations" (print output) in the suite and in the README count. A demonstration that cannot fail is documentation, not a test.

**Status:** Open.

---

## 3. Tenant isolation

### L-007: Multi-tenant registration silently overwrites on tenant_id collision — OPEN

**Observed:** 2026-12-10

`api/multi_tenant.lua` `register_tenant(name, tenant_id)` assigns `MultiTenant.tenants[tenant_id] = {...}` without checking for an existing entry. Registering tenant `"A"` and tenant `"B"` both with `tenant_id = "t1"` succeeds silently; the second overwrites the first.

Reproduction:

    luajit -e 'package.path="api/?.lua;"..package.path;
      local M=require("multi_tenant");
      M.register_tenant("A","t1");
      M.register_tenant("B","t1");
      print("collision survived")'

Output: `collision survived`.

**Impact:** In a multi-tenant compliance system, one institution's data can overwrite another's via a tenant_id collision. The `isolate()` function then writes parties into whichever tenant holds the ID last.

**Fix (2026-12-25):** `register_tenant` returns `{error="tenant_id already registered"}`
if the ID exists — no silent overwrite. Verified: registering "A" and "B" on
"t1" → second returns the error; `tenants["t1"].name == "A"` (first survives).

**Status:** Resolved 2026-12-25.

**Bonus fix (L-007b):** `list_tenants()` used `#tenant.parties` on a hash
table (returns 0). Replaced with `pairs()` count. Verified: 2 parties
isolated → `party_count == 2`.

---

## 4. Scope and composition

## L-008: Python scope — no Python in project code

**Updated 2026-12-25:** the one Python file (`consumer.py`) was an orphaned
example — it imports `redis`, which was never installed, and no other part
of the stack touches Redis. Removed. The architecture is Lua + Zig + Perl
+ Julia only.

**Status:** Resolved 2026-12-25.


---

### L-009: DORA Article 28 register is not maintained by PartyVault — OPEN (documentation)

**Observed:** 2026-12-10

DORA Article 28(3) requires financial entities to maintain a register of all contractual arrangements with ICT third-party service providers, containing contract dates, service descriptions, data-processing locations, and termination terms, with the vendor identified by LEI where available.

PartyVault provides the **LEI identification** and **Ed25519 attestation** layer that feeds such a register. It does not maintain the register itself. Contract dates, service descriptions, data locations, and termination terms are out of scope.

**Impact:** The README's "Aligns with DORA Art. 28 — register of ICT third parties" implies PartyVault *is* the register. It is not. The correct claim is "supports DORA Article 28 evidence generation."

**Proposed fix:** adjust the README regulatory section to state the boundary explicitly, keeping the existing disclaimer ("compliance decisions remain with the regulated entity").

**Status:** Open (documentation precision).

---

### L-010: KYC/AML scope — identity verification, not financial-crime screening — OPEN (documentation)

**Observed:** 2026-12-10

PartyVault validates LEIs and signs party identities. It does not perform sanctions screening, PEP checks, adverse-media monitoring, or transaction monitoring. Those are the regulated entity's responsibility and require separate tooling.

**Impact:** "KYC/AML" in the README, listed alongside DORA, implies a broader scope than the tool provides. KYC/AML and DORA are different regulations; they are adjacent in financial services but they are not the same obligation.

**Proposed fix:** split the regulatory claims — "supports DORA Article 28 evidence generation" and "supports KYC/AML identity evidence" as two separate sentences, each precise.

**Status:** Open (documentation precision).

---

## 5. Security and repository history

### L-011: SSH private key present in git history (dead, confirmed not on GitHub) — RESOLVED

**Observed:** 2026-12-10

`id_ed25519.pub` at the repository root (464 bytes) began with `-----BEGIN OPENSSH PRIVATE KEY-----`. Fingerprint: `SHA256:OOLmp9hUS3a15BLNQqT/HvSYUKkKv4eLoYwE4cqUcZM pan283@gmail.com`. Present in history; last touched in commit `6f0762e`. The commit `4a73aec` ("secret redaction") addressed a **different** secret (echoed in `run_demo.sh`), not the SSH key.

The key is **not** among the three keys registered on the `Chikimonki` GitHub account (fingerprints `qmoVDDKS…`, `olkH8dGTNh3…`, `lVZ6sMNvbj7…`). It was therefore never authorised for GitHub access and is dead with respect to this repository.

**Impact:** The key remains in git history at and after `6f0762e` for anyone who clones with full history. Because the key is not authorised anywhere on GitHub, it cannot be used to access this repository or the account. It may still be authorised on a server or service not checked here; if so, revoke it there.

**Proposed fix:** the file is removed from the working tree. A history rewrite (`git filter-repo --path id_ed25519.pub --invert-paths`) is optional, not required, while the key remains unauthorised. Add `id_ed25519*`, `*.pem`, `*.key` to `.gitignore` (done 2026-12-10).

**Status:** Resolved for GitHub access 2026-12-10; history purge optional.

---

### L-012: has_zig substring concern — no observed false positive — RESOLVED

**Originally raised:** 2026-12-09, hypothesised that `data:find("zig", 1, true)` might match "zigzag"/"buzzing".

**Tested:** 2026-12-10, on Zig 0.13.0 (158 MB) and Zig 0.14.1 (25 MB). Both correctly report `has_zig: True`. Sampled matches are all genuine Zig compiler markers (`zig_error_{}`, `__zig_is_named_enum_value_{}`, `zig_atomicrmw_{s}`). No incidental substring matches observed.

**Status:** Resolved 2026-12-10 — the concern was theoretical.

---

## 6. Verification paths

### L-013: Zig crypto binary — RESOLVED (as of 2026-12-14)

**Originally observed:** 2026-12-10

`./zig-out/bin/partyvault-crypto` printed `[ZIG/CRYPTO] Processing party records...` and produced no further output during the session.

**Resolved 2026-12-14:** L-003 confirms the same binary now works via `io.popen` from Lua (`sign`, `verify`, `sign_party` all return within the test suite; the signature was independently verified with the `cryptography` library). The binary is functional.

**Remaining note:** interactive invocation (`./partyvault-crypto` with no piped stdin) may still block — the working path is piped (`io.popen` from Lua, or `partyvault-crypto sign < file`). Use the piped form.

**Status:** Resolved 2026-12-14 (piped invocation works; interactive invocation untested).

---

### L-014: Fleet verification used random number generator — RESOLVED

**Observed:** 2026-12-10

`lua/fleet.lua` `verify_party(party_name, party_lei)`:

    verified = math.random() > 0.1

Every call returned a random verified/unverified result at 90% probability. `party_name` and `party_lei` were not used. This was the core verification function of a compliance tool.

**Fix (2026-12-10).** Replaced with deterministic check: LEI format validity (via `gleif_lookup.validate_format`) AND node status == "ACTIVE". Result includes a `reason` field explaining why a party verified or not. Same input → same output.

**Verification:** run twice with the same input, output byte-identical:


Clearstream true LEI format valid, node active
Euroclear false node not active (status: PENDING)


REST `/verify` (the corresponding HTTP route) was fixed in the same session.

**Status:** Resolved 2026-12-10.

---

### L-015: REST /party/:id returns hardcoded trust_score = 100 — OPEN

**Observed:** 2026-12-10

`api/rest_api.lua` route `/party/:id` returns `trust_score = 100` for any ID. No database lookup, no verification. `/verify` was fixed in the same session (see L-014); `/party/:id` remains hardcoded.

**Impact:** An API consumer requesting a specific party gets `trust_score = 100` regardless of whether the party exists or is compliant.

**Proposed fix:** wire to the party store (SQLite/PostgreSQL) or return `NOT_FOUND` when the party is absent.

**Status:** Open.

---

### L-016: ml_trust_score is a weighted rule engine, not a trained model — OPEN

**Observed:** 2026-12-11

`lua/ml_trust_score.lua` implements a hand-weighted feature scorer: `lei_valid=25`, `country_risk=20`, `entity_type=15`, etc. The `learn()` function adjusts **one** parameter (`historical_penalty`) via gradient descent. Feature weights are not learned.

**Impact:** The README's "ML trust scoring learns from labelled examples" overstates the scope. This is calibrated rule-based scoring, not a trained model. It is deterministic and useful; it is not ML in the sense a compliance reviewer would expect.

**Proposed fix:** describe it as "adaptive rule-based scoring calibrated from labelled examples." If real ML is wanted, that's a separate project (feature learning, held-out validation, model persistence).

**Status:** Open (documentation precision).

---

## L-017: Dependabot alerts — 72 (2 critical) via system pip-freeze

**Observed:** 2026-12-25 — 72 vulnerabilities from `requirements.txt`.

**Diagnosis:** `requirements.txt` was a full system `pip freeze`
(ubuntu-pro-client, python-apt, Twisted, tornado, …) — not the project's
dependencies. The one Python file (`consumer.py`) imported `redis`, which
was never installed; it was an orphaned sketch.

**Fix (2026-12-25):** `consumer.py` and `requirements.txt` removed. No
Python in project code. Dependabot has nothing to scan.

**Status:** Resolved 2026-12-25.

---

## 7. Validated behaviours

Confirmed by source reading or test output. Listed so an auditor can see what is *not* in dispute.

| Behaviour | Evidence |
| :--- | :--- |
| **Ed25519 sign/verify** | Independent verification with Python `cryptography` — valid RFC 8032 signature (L-003) |
| **BLAKE3 fingerprinting** | `zig/src/main.zig` lines 22, 37, 281 — `std.crypto` usage, real |
| **Keystore persistence** | Same key on second `keygen`; SEED + PUBLIC stored in `output/keypair.txt` (0600) |
| **Fleet registration with real LEIs** | Test 3 registers Clearstream, Euroclear, BNY Mellon, Deutsche Bank, Goldman Sachs; `Fleet.status()` returns 5 nodes |
| **Deterministic fleet verification** | `Fleet.verify_party` returns identical results on repeated invocation (L-014) |
| **Real LEI validation (offline)** | ISO 17442 mod-97-10 checksum; rejects wrong length and bad checksum (L-001) |
| **Real GLEIF lookup (online)** | HTTP GET against `api.gleif.org`, parsed legal name returned for a real LEI (L-001) |
| **Air-gapped default** | `api/gleif_lookup.lua` line 5 — `enabled = false` |
| **Pipeline architecture** | Directory structure: `perl/` → `zig/` → `lua/` → `julia/` |

Each of these is either source-verified or test-verified. None is inferred.

---

## Cross-project limitations

The bundled `gullwing` wrapper inherits Gullwing's own limitations. For supply-chain delta and SBOM findings, see [Gullwing's LIMITATIONS.md](../moabi/src/LIMITATIONS.md), specifically:

- L-013 (delta false positive on version upgrades)
- L-014 (SBOM symlink returns zero components)

---

## How to cite this file

If citing PartyVault in a paper, audit report, or regulatory submission, cite **this file** alongside any capability claim from the README. The two are intended to be read together. A capability stated in the README without a corresponding validated behaviour here should be treated as aspirational.

*Last reviewed: 2026-12-16. Next review: after L-007 (multi-tenant collision) and L-015 (REST /party/:id) are addressed.*
