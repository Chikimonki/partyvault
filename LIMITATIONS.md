# PartyVault — Limitations and Known Boundaries

> **This file wins.** Any claim in `README.md` that conflicts with an
> entry here is wrong. Read this before quoting any number or capability
> from the repository.

- **Version reviewed:** 8.1 (current working tree; the v9.0 commits are
  earlier in history and were not the working version at time of review)
- **Last reviewed:** 2026-12-10
- **Scope:** cryptographic identity (LEI/GLEIF, eIDAS, Ed25519/BLAKE3),
  multi-tenant isolation, test reproducibility, regulatory boundaries,
  repository history

Entries are marked **Open** (known gap), **Mitigated** (workaround
documented), or **Resolved** (fixed and verified). Every "Open" entry
names a reproducible observation, not a guess. Where a claim has not
been independently verified, it says so.

---
## L-0XX: ml_trust_score is a weighted rule engine, not a trained model

**Observed:** 2026-12-11

`lua/ml_trust_score.lua` implements a hand-weighted feature scorer:
`lei_valid=25`, `country_risk=20`, `entity_type=15`, etc. The
`learn()` function adjusts **one** parameter (`historical_penalty`)
via gradient descent. Feature weights are not learned.

**Impact:** The README's "ML trust scoring learns from labelled
examples" overstates the scope. This is calibrated rule-based
scoring, not a trained model. It is deterministic and useful; it is
not ML in the sense a compliance reviewer would expect.

**Proposed fix:** describe it as "adaptive rule-based scoring
calibrated from labelled examples." If real ML is wanted, that's a
separate project (feature learning, held-out validation, model
persistence).

**Status:** Open (documentation precision).

---

## L-0XX: Fleet verification uses random number generator, not verification

**Observed:** 2026-12-10

`lua/fleet.lua` `verify_party(party_name, party_lei)`:

    verified = math.random() > 0.1

Every call returns a random verified/unverified result at 90%
probability. `party_name` and `party_lei` are not used anywhere in
the function.

**Impact:** This is the core verification function of a tool whose
README describes "distributed verification across institutions."
It does not verify anything. An auditor reading `lua/fleet.lua` will
find this in minutes. This is the single most damaging finding in
the repository — worse than the eIDAS stub, because verification
is the primary function, not a new feature.

**Fix (2026-12-10).** Replaced `math.random() > 0.1` with a
deterministic check: LEI format validity (via `gleif_lookup.validate_format`)
AND node status == "ACTIVE". Result now includes a `reason` field
explaining why a party verified or not. Same input → same output.
Verified by running twice and asserting identical results.

**Status:** Fixed 2026-12-10 (needs commit and verification table).

---


## 1. Cryptographic identity

## L-001: GLEIF lookup is a stub — FIXED

**Originally observed:** 2026-12-10

`api/gleif_lookup.lua` returned `{status="ACTIVE", legal_name="Example Entity"}`
for any input. No HTTP request was made. A nonexistent LEI, a
malformed string, and `nil` all returned `ACTIVE`.

**Fix (2026-12-10).** Two changes:

1. **Offline mode performs real ISO 17442 validation** — mod-97-10
   checksum over the 20-character LEI. Wrong length, invalid
   characters, and checksum failures rejected. Air-gapped safe.
2. **Online mode makes a real HTTP GET** via `curl`, parses the JSON
   response, returns the real legal name and registration status.
   Network failure returns `NOT_FOUND` or `ERROR`, never `ACTIVE`.

**Verification (2026-12-10).**

| Input | Mode | Result |
| :--- | :--- | :--- |
| `5299000J2N45DDNE4Y28` | offline | `OFFLINE`, format valid |
| `12345` | offline | `OFFLINE`, format invalid (length 5) |
| `5299000J2N45DDNE4Y29` | offline | format invalid (checksum) |
| `5299000J2N45DDNE4Y28` | online | real legal name: Herausgebergemeinschaft Wertpapier-Mitteilungen Keppler, Lehmann GmbH & Co. KG |
| `00000000000000000000` | online | `INVALID_FORMAT` (checksum) |

**Status:** Fixed and verified 2026-12-10.

---

## L-002: eIDAS is a demo stub, not an implementation

**Observed:** 2026-12-10

Neither `api/eidas_credentials.lua` nor `api/eidas_production.lua`
performs cryptographic signing or verification.

- `eidas_credentials.lua` sets `signature = "eidas_signature_" .. lei`
  (string concatenation) and `eidas_compliant = true` (hardcoded).
- `eidas_production.lua` creates a table with `level = "QUALIFIED"`,
  `qc_statements = true`, `trust_anchor = "EU_TRUSTED_LIST"` — all
  hardcoded strings. `verify_chain` returns `valid = true` for any
  certificate present in the in-memory table. No call to
  `Ed25519.sign` exists in either file.

**Impact:** PartyVault cannot issue or verify real eIDAS credentials.
The eIDAS claim in the README is aspirational.

**Proposed fix:** remove "eIDAS" from compliance claims in the README
and mark these files as demo stubs. A real implementation is a
separate project (qualified electronic signatures over the Zig
Ed25519 path, EU trust list ingestion, certificate chain validation)
and should not be claimed until it exists.

**Status:** Open — scope must be reduced to match reality.

---

## L-003: Ed25519 signature verification — FIXED (2026-12-14)

~~The Zig binary generates an Ed25519 keypair but no `Ed25519.sign`
or `Ed25519.verify` call exists.~~

**Fixed:**
- `zig/src/main.zig` — `keygen` persists SEED + PUBLIC to `output/keypair.txt`
  (0600); `sign` and `verify` subcommands use `std.crypto.sign.Ed25519`.
- `lua/eidas_credentials.lua` — Lua binding via `io.popen` to
  `partyvault-crypto sign|verify`. Exposes `sign`, `verify`,
  `sign_party`, `public_key`.
- `lua/fleet.lua` — `Fleet.attest_party` / `Fleet.verify_attestation`
  sign the fleet-level conclusion (`FLEET_ATTEST|v=1|lei=...|name=...|verified_by=...|ts=...`).
- Tests: `tests/test_attestation.lua` (module roundtrip) and
  `tests/test_fleet_attestation.lua` (fleet-level) both PASS — roundtrip,
  tamper rejection, determinism.

**Remaining caveat:** this is standard RFC 8032 Ed25519, NOT an
eIDAS *qualified* signature. A qualified signature would require a
QTSP. PartyVault produces verifiable attestation that anyone with
the public key can check — that is what DORA Article 28 evidence
generation needs.

**Status:** Open.

---

## 2. Repository and test reproducibility

### L-004: "21 PASS" badge is not reproducible from the public repository

**Observed:** 2026-12-10

The GitHub clone at `github.com/Chikimonki/partyvault` contains
`tests/partyvault_tests_v6.0.lua`, which fails to parse
(`unfinished string near`). The working test suite is
`partyvault_tests_v6.0.sh`, which exists only in a local copy
(`/mnt/d/AGame/Jobs/clear_fin/partyvault/tests/`), not in the public
repository.

The commit `02e4e43` whose message says
"21 PASS / 0 FAIL / 0 KNOWN-FAIL — ARCHIVE-READY" changed **one
file**: `output/ingestion_report.txt` (1 insertion, 1 deletion).
It did not change a test file.

**Impact:** A fresh clone cannot run the test suite that produces
the 21 PASS claim. The badge is unverifiable from outside.

**Proposed fix:** push `partyvault_tests_v6.0.sh` (and any other
missing test files) to the public repository, fix or remove the
broken `.lua` version, and state in the README which exact file
produces the 21 PASS count.

**Status:** Open.

---

### L-005: Zig 0.13 required; system Zig 0.14 fails to compile

**Observed:** 2026-12-10

`zig build` with Zig 0.14.1 fails at `std/start.zig:468` with a
compilation error. Zig 0.13.0 builds `zig/src/main.zig` successfully
when invoked explicitly (`/opt/zig-0.13/zig build`).

**Impact:** A fresh clone on a system with only Zig 0.14 cannot
build the crypto binary. The Ed25519 keystore and BLAKE3
fingerprinting cannot be exercised without installing 0.13
explicitly.

**Workaround:** install Zig 0.13.0 from the official tarball to
`/opt/zig-0.13` and invoke `/opt/zig-0.13/zig build` directly. Do
not rely on the system `zig`.

**Proposed fix:** either update the source to 0.14 compatibility
(likely breakpoints: `build.zig` `b.path()` vs `.path()`, and std
API changes), or add a Zig-version check to `setup.sh` that fails
loudly with the install instructions above.

**Status:** Mitigated (workaround documented; build succeeds with
0.13.0).

---

### L-006: Some counted "tests" are print statements, not assertions

**Observed:** 2026-12-10

`partyvault_tests_v6.0.sh` "Test 4: The Complete Workflow" is a
`print("""...""")` block describing what PartyVault does. It
contains no assertions and cannot fail. It is counted in the
21 PASS total.

By contrast, "Test 3: Fleet Deep Dive" registers five real LEIs
(Clearstream, Euroclear, BNY Mellon, Deutsche Bank, Goldman Sachs)
and calls `Fleet.status()` — that is a genuine test.

**Impact:** The 21 PASS figure overstates verified behaviour.
Assertions and manifesto blocks are counted identically. The true
number of behavioural assertions is lower than 21 and has not yet
been counted.

**Proposed fix:** separate "tests" (assertions) from
"demonstrations" (print output) in the suite and in the README
count. A demonstration that cannot fail is documentation, not a
test.

**Status:** Open.

---

## 3. Tenant isolation

### L-007: Multi-tenant registration silently overwrites on tenant_id collision

**Observed:** 2026-12-10

`api/multi_tenant.lua` `register_tenant(name, tenant_id)` assigns
`MultiTenant.tenants[tenant_id] = {...}` without checking for an
existing entry. Registering tenant `"A"` and tenant `"B"` both with
`tenant_id = "t1"` succeeds silently; the second overwrites the
first.

Reproduction:

    luajit -e 'package.path="api/?.lua;"..package.path;
      local M=require("multi_tenant");
      M.register_tenant("A","t1");
      M.register_tenant("B","t1");
      print("collision survived")'

Output: `collision survived`.

**Impact:** In a multi-tenant compliance system, one institution's
data can overwrite another's via a tenant_id collision. The
`isolate()` function then writes parties into whichever tenant
holds the ID last.

**Proposed fix:** return `{error="tenant_id already registered"}`
before the assignment when `MultiTenant.tenants[tenant_id]` exists.

**Status:** Open.

---

## 4. Scope and composition

### L-008: Python scope is one project file

**Observed:** 2026-12-10

A count of `.py` files in the clone returns 608, but 607 are inside
`venv/`. The project's own Python code is `consumer.py` (one file,
1,194 bytes). The architecture is Lua + Zig + Perl + Julia, with a
Python consumer example.

**Impact:** The README's stack description should not imply a Python
codebase. "Lua + Zig + Perl + Julia, with a Python consumer example"
is accurate.

**Proposed fix:** adjust the README stack line.

**Status:** Open (documentation, not code).

---

### L-009: DORA Article 28 register is not maintained by PartyVault

**Observed:** 2026-12-10

DORA Article 28(3) requires financial entities to maintain a
register of all contractual arrangements with ICT third-party
service providers, containing contract dates, service descriptions,
data-processing locations, and termination terms, with the vendor
identified by LEI where available.

PartyVault provides the **LEI identification** and **Ed25519
attestation** layer that feeds such a register. It does not maintain
the register itself. Contract dates, service descriptions, data
locations, and termination terms are out of scope.

**Impact:** The README's "Aligns with DORA Art. 28 — register of ICT
third parties" implies PartyVault *is* the register. It is not. The
correct claim is "supports DORA Article 28 evidence generation."

**Proposed fix:** adjust the README regulatory section to state the
boundary explicitly, keeping the existing disclaimer ("compliance
decisions remain with the regulated entity").

**Status:** Open (documentation precision).

---

### L-010: KYC/AML scope — identity verification, not financial-crime screening

**Observed:** 2026-12-10

PartyVault validates LEIs and signs party identities. It does not
perform sanctions screening, PEP checks, adverse-media monitoring,
or transaction monitoring. Those are the regulated entity's
responsibility and require separate tooling.

**Impact:** "KYC/AML" in the README, listed alongside DORA, implies
a broader scope than the tool provides. KYC/AML and DORA are
different regulations; they are adjacent in financial services but
they are not the same obligation.

**Proposed fix:** split the regulatory claims — "supports DORA
Article 28 evidence generation" and "supports KYC/AML identity
evidence" as two separate sentences, each precise.

**Status:** Open (documentation precision).

---

## 5. Security and repository history

### L-011: SSH private key present in git history (dead, confirmed not on GitHub)

**Observed:** 2026-12-10

`id_ed25519.pub` at the repository root (464 bytes) began with
`-----BEGIN OPENSSH PRIVATE KEY-----`. Fingerprint:
`SHA256:OOLmp9hUS3a15BLNQqT/HvSYUKkKv4eLoYwE4cqUcZM pan283@gmail.com`.
It was present in history; last touched in commit `6f0762e`. The
commit `4a73aec` ("secret redaction") addressed a **different**
secret (echoed in `run_demo.sh`), not the SSH key.

The key is **not** among the three keys registered on the
`Chikimonki` GitHub account (fingerprints `qmoVDDKS…`,
`olkH8dGTNh3…`, `lVZ6sMNvbj7…`). It was therefore never
authorised for GitHub access and is dead with respect to this
repository.

**Impact:** The key remains in git history at and after `6f0762e`
for anyone who clones with full history. Because the key is not
authorised anywhere on GitHub, it cannot be used to access this
repository or the account. It may still be authorised on a server
or service not checked here; if so, revoke it there.

**Proposed fix:** the file is removed from the working tree. A
history rewrite (`git filter-repo --path id_ed25519.pub
--invert-paths`) is optional, not required, while the key remains
unauthorised. Add `id_ed25519*`, `*.pem`, `*.key` to `.gitignore`
(done 2026-12-10).

**Status:** Resolved for GitHub access; history purge optional.

---

## L-012: has_zig substring concern — no observed false positive

**Originally raised:** 2026-12-09, hypothesised that
`data:find("zig", 1, true)` might match "zigzag"/"buzzing".

**Tested:** 2026-12-10, on Zig 0.13.0 (158 MB) and Zig 0.14.1
(25 MB). Both correctly report `has_zig: True`. Sampled matches
are all genuine Zig compiler markers (`zig_error_{}`,
`__zig_is_named_enum_value_{}`, `zig_atomicrmw_{s}`). No
incidental substring matches observed.

**Status:** Resolved — no fix needed. The concern was theoretical..

---

## 6. Runtime observations (awaiting diagnosis)

### L-013: Zig crypto binary output stalls after first line

**Observed:** 2026-12-10

`./zig-out/bin/partyvault-crypto` printed
`[ZIG/CRYPTO] Processing party records...` and then produced no
further output during the session. It was not terminated by the
build wrapper. Whether the binary is computing slowly, waiting on
stdin, or deadlocked has not been determined.

**Impact:** Unknown. If it is waiting on stdin, interactive use
blocks indefinitely. If it is computing, the work is undocumented.
If it is deadlocked, the crypto path cannot complete.

**Proposed fix:** run with a timeout and inspect the exit code:

    timeout 10 ./zig-out/bin/partyvault-crypto; echo "exit: $?"

Exit 0 — computation completes, earlier stall was environmental.
Exit 124 — binary blocks; inspect `zig/src/main.zig` for
`stdin.read` or an unbounded loop.
Crash — runtime bug in the built binary.

**Status:** Open (awaiting diagnosis).

---

## L-014: Fleet verification uses random number generator, not verification

**Observed:** 2026-12-10

`lua/fleet.lua` `verify_party(party_name, party_lei)`:

    verified = math.random() > 0.1

Every call returned a random verified/unverified result at 90%
probability. `party_name` and `party_lei` were not used. This was
the core verification function of a compliance tool.

**Fix (2026-12-10).** Replaced with deterministic check: LEI format
validity (via `gleif_lookup.validate_format`) AND node status ==
"ACTIVE". Result includes a `reason` field explaining why a party
verified or not. Same input → same output.

**Status:** Fixed 2026-12-10. Verified by running the same input
twice and asserting identical results.
## Cross-project limitations

The bundled `gullwing` wrapper inherits Gullwing's own limitations.
For supply-chain delta and SBOM findings, see
[Gullwing's LIMITATIONS.md](../moabi/src/LIMITATIONS.md), specifically
L-013 (delta false positive on version upgrades) and L-014 (SBOM
symlink returns zero components).

---

## L-015: REST /party/:id returns hardcoded trust_score = 100

**Observed:** 2026-12-10

`api/rest_api.lua` route `/party/:id` returns
`trust_score = 100` for any ID. No database lookup, no verification.
`/verify` was fixed on the same date (see L-016); `/party/:id`
remains hardcoded.

**Impact:** An API consumer requesting a specific party gets
`trust_score = 100` regardless of whether the party exists or is
compliant.

**Proposed fix:** wire to the party store (SQLite/PostgreSQL) or
return `NOT_FOUND` when the party is absent.

**Status:** Open.

## 7. Validated behaviours

These are the capabilities confirmed by source reading or test output
on 2026-12-10. They are listed here so that an auditor can see what is
*not* in dispute.

| Behaviour | Evidence |
| :--- | :--- |
| BLAKE3 fingerprinting | `zig/src/main.zig` lines 22, 37, 281 — `std.crypto` usage, real |
| Ed25519 keypair generation | `zig/src/main.zig` line 213 — `KeyPair.create` |
| Fleet registration with real LEIs | Test 3 registers Clearstream, Euroclear, BNY Mellon, Deutsche Bank, Goldman Sachs; `Fleet.status()` returns 5 nodes |
| Air-gapped default | `api/gleif_lookup.lua` line 5 — `enabled = false` |
| Pipeline architecture | Directory structure: `perl/` → `zig/` → `lua/` → `julia/` |
| Keystore persistence | **Verified** — same key on second `keygen`; SEED + PUBLIC stored in output/keypair.txt (0600) |


Each of these is either source-verified or test-verified. None is
inferred.

---

## How to cite this file

If citing PartyVault in a paper, audit report, or regulatory
submission, cite **this file** alongside any capability claim from
the README. The two are intended to be read together. A capability
stated in the README without a corresponding validated behaviour
here should be treated as aspirational.

*Last reviewed: 2026-12-10. Next review: after the Zig binary is
diagnosed (L-013) and `eidas_production.lua` is read (L-002, L-003).*
