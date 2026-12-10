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

## 1. Cryptographic identity

### L-001: GLEIF lookup is a stub — returns hardcoded ACTIVE for any input

**Observed:** 2026-12-10

`api/gleif_lookup.lua` `lookup(lei)` returns
`{status="ACTIVE", legal_name="Example Entity"}` for any input when
`enabled=true`. No HTTP request is made. The `base_url`
(`https://api.gleif.org/api/v1/lei-records/`) is defined but never
used. A nonexistent LEI, a malformed string, and `nil` all return
`ACTIVE`.

Offline mode (the default) correctly returns
`{status="OFFLINE", note="Air-gapped mode"}`.

**Impact:** Online-mode LEI validation does not validate. The
README's LEI claim implies GLEIF verification; the code does not
perform it. Offline mode is honest; online mode is not.

**Proposed fix:** implement the HTTP GET against the GLEIF API,
parse `data.attributes`, return `status="NOT_FOUND"` for 404,
`status="ERROR"` for network failure. Until then, describe online
mode as "stub" in the README.

**Status:** Open (critical for compliance use).

---

### L-002: eIDAS credential signing is a stub

**Observed:** 2026-12-10

`api/eidas_credentials.lua`:

- `signature = "eidas_signature_" .. party_data.lei` — string
  concatenation, not a cryptographic signature. Anyone can forge it.
- `local expires = os.time() >= os.time()` — always true. The
  expiry check compares the current time to itself; expired
  credentials always pass.
- `eidas_compliant = true` — hardcoded. No eIDAS conformance
  verification is performed.

`api/eidas_production.lua` exists and contains a `verify_chain`
function; its content has not been reviewed here. If it implements
real signing and verification, the stub is demo-only and this entry
should be updated to say so. If it does not, eIDAS is a label rather
than a feature.

**Impact:** Credentials issued via `eidas_credentials.lua` are not
cryptographically verifiable and do not attest eIDAS compliance.
They are demo artifacts.

**Proposed fix:** review `eidas_production.lua`; if it is the real
path, wire it in and mark the stub as demo-only. If not, remove
"eIDAS" from the compliance claim until real signing exists.

**Status:** Open (critical for regulatory claim).

---

### L-003: Ed25519 signature verification — needs confirmation

**Observed:** 2026-12-10

`zig/src/main.zig` line 213 creates an Ed25519 keypair
(`std.crypto.sign.Ed25519.KeyPair.create`), and line 23 defines an
`attestation_signature` field. Signing is implemented.

A search of `zig/src/main.zig` for `Ed25519.verify` or `verify(`
returned no output. **No Ed25519 signature verification function was
found in the Zig crypto module.** The Lua-level `verify_*` functions
(`EIDASCredentials.verify_credential`, `Fleet.verify_party`,
`rule_engine.verify_across_fleet`, `RestAPI.routes["/verify"]`)
perform lookup and party checks, not cryptographic signature
verification. `EIDASProduction.verify_chain` has not been read.

**Impact:** A signature that cannot be verified is half a
cryptographic system. If `eidas_production.lua` performs real
verification, this is a documentation gap. If it does not, the
Ed25519 attestation is write-only.

**Proposed fix:** read `api/eidas_production.lua` and
`zig/src/main.zig` in full. If no verify path exists, implement one
and add a round-trip test (`sign → corrupt → verify should fail`).

**Status:** Open (needs confirmation by reading the production file).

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

## L-014: delta flags legitimate version upgrades as CRITICAL supply-chain changes

**Observed:** 2026-12-10

Comparing Zig 0.13.0 (`/opt/zig-0.13/zig`) against Zig 0.14.1
(`/usr/lib/zig0.14/bin/zig`) — two official releases of the same
tool — `gullwing delta` returns:

    [VERDICT]  SUPPLY CHAIN CHANGE — CRITICAL
    Weight: 8.5  |  Changes: 5  |  Critical: 1

The changes detected are real (ELF type EXEC→DYN, memory regions
9→14, executable regions 2→3) and are consistent with a normal
version build. The verdict is wrong.

**Root cause:** delta weights every detected change as risk and
has no concept of "expected version difference." In particular:

- ML class change `DLLs → Scripts` carries weight 3.0 — the highest
  single signal in the table. Both labels are out-of-distribution
  artifacts (see L-002 in the Gullwing limitations; both binaries
  are Zig compilers, neither is a DLL or a Script). Delta treats
  the difference between two wrong labels as critical evidence.
- This contradicts `converge()`, which weights uncorroborated ML
  at 0 (informational only). The two subsystems treat the same
  layer oppositely.

**Impact:** A compliance officer running delta between vendor
versions v1.0 and v1.1 gets "CRITICAL SUPPLY CHAIN CHANGE". They
either escalate a false alarm or stop using the tool.

**Proposed fix:** introduce a third verdict tier —
IDENTICAL / DIFFERENT_VERSION / SUSPICIOUS_CHANGE. Weight ML
changes at 0, consistent with convergence. Reserve CRITICAL for
changes not explained by a version bump (e.g. altered DT_NEEDED
on a same-size binary, new network syscalls in a previously
air-gapped tool).

**Status:** Open (false positive on known-good input).

---

## L-015: SBOM scanner returns zero components for symlink paths

**Observed:** 2026-12-10

`gullwing sbom /opt/zig-0.13/zig` → 1 component (real file).
`gullwing sbom /usr/bin/zig` → 0 components (symlink to
`../lib/zig0.14/bin/zig`).

**Root cause:** `moabi-sbom.lua` invokes
`find <path> -maxdepth 1 -type f`. `find` does not follow
symlinks by default, and `-type f` is false for a symlink. A
symlink target is never examined.

**Impact:** Single-file SBOM requests on symlinks silently
produce empty output. Many `/usr/bin` entries are symlinks.
Directory scans (e.g. `gullwing sbom /usr/bin`) find real files
and are unaffected, so the bug is only visible on single-symlink
invocations.

**Proposed fix:** resolve symlinks before scanning
(`realpath <path>`), or add `-L` to the `find` invocation for
single-file targets.

**Status:** Open.
---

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
| Keystore persistence | Claimed by commit `54d3b10`; independent verification pending (run the crypto binary twice, compare keypair) |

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
