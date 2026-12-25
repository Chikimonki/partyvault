# PartyVault — Technical Note

**Version:** 1.0 · **Date:** December 2026 · **Licence:** MIT
**Repo:** https://github.com/Chikimonki/PartyVault

## 1. What PartyVault is

PartyVault is an identity-verification layer for regulated
counterparties. It validates LEIs against ISO 17442, generates
deterministic BLAKE3 fingerprints of party records, computes a trust
score, and produces a cryptographic attestation that any holder of the
public key can verify.

The attestation is standard RFC 8032 Ed25519. It is not, and does not
claim to be, an eIDAS qualified signature — that would require an
accredited QTSP. What PartyVault produces is a signed, reproducible
evidence bundle suitable for a DORA Article 28 register: any verifier
can independently check the signature, the fingerprint, and the trust
score.

## 2. Architecture

    +-------------+      +-------------+      +-------------+
    |  Perl       | ---> |  Zig        | ---> |  Lua        |
    |  (cleansing)|      |  (BLAKE3 +  |      |  (rules +   |
    |             |      |  Ed25519)   |      |  fleet)     |
    +-------------+      +-------------+      +-------------+
                               |
                               v
                          +----------+
                          | Julia    |
                          | (analytics)
                          +----------+

Four-language pipeline, each layer chosen for what it does best:
Perl for text cleansing, Zig for cryptographic primitives at zero-GC,
Lua for hot-swappable regulatory rules and fleet orchestration, Julia
for numerical analytics.

## 3. Cryptographic identity

### 3.1 Fingerprinting (BLAKE3)

    fingerprint = BLAKE3(legal_name | country | lei | entity_type)

Deterministic, 32 bytes, hex-encoded for output. Two records that
describe the same party must produce the same fingerprint, which is
what makes the evidence reproducible.

### 3.2 Attestation (Ed25519)

    keygen  → SEED + PUBLIC in output/keypair.txt (0600)
    sign    → partyvault-crypto sign < canonical_message
    verify  → partyvault-crypto verify <PUB> <SIG> < canonical_message

Canonical message per-party:

    FLEET_ATTEST|v=1|lei=<lei>|name=<name>|verified_by=<nodes>|ts=<unix>

The signature proves the fleet's keypair attested to the conclusion at
timestamp `ts`. It does not cover the per-node evidence table
(reasons, per-node detail) — that is checked by re-running
`Fleet.verify_party` and comparing.

### 3.3 Trust model

- **Keypair is pinned out-of-band.** A verifier must know the fleet's
  public key before it can trust a signature. `output/keypair.txt`
  is the local store; in a multi-fleet deployment, the public key is
  registered in the Fleet's pin list (see `Fleet.register_node`).
- **Deterministic.** Same message, same key, same signature. No
  nonce, no randomness in the signing path. Ed25519 is a deterministic
  signature algorithm (RFC 8032 §5.1.6).
- **Tamper-evident.** Any change to the message or signature flips
  verification to fail (see `tests/test_attestation.lua` and
  `tests/test_fleet_attestation.lua`).

## 4. Verification path

    Fleet.verify_party(name, lei)   → per-node results table
    Fleet.attest_party(name, lei)   → { results, attestation }
    Fleet.verify_attestation(att)   → true/false

`attest_party` runs `verify_party`, collects the ACTIVE nodes that
verified the party, builds the canonical message, and signs it with
the fleet keypair. It returns both the per-node evidence and the
attestation.

## 5. Test coverage

    luajit tests/test_attestation.lua          # module-level roundtrip
    luajit tests/test_fleet_attestation.lua    # fleet-level roundtrip

Both assert:
- signature is 128 hex chars (64 bytes)
- verify() returns true for the original message
- verify() returns false for a tampered message
- verify() returns false for a tampered signature
- signing is deterministic (same input → same signature)

## 6. Compliance mapping

| Requirement | Where satisfied |
|---|---|
| ISO 17442 (LEI) format + checksum validation | `gleif_lookup.validate_format`, called by `Fleet.verify_party` |
| DORA Article 28 — evidence generation | `Fleet.attest_party` output, verifiable via `Fleet.verify_attestation` |
| Deterministic evidence | BLAKE3 fingerprint + Ed25519 signature, no randomness |
| Air-gapped operation | zero cloud dependencies, zero API keys, no network required for sign/verify |
| Independent verifiability | any holder of the public key can verify — no PartyVault instance required |

## 7. Limitations (honest)

- **Not eIDAS-qualified.** No QTSP, no qualified certificate. Standard
  RFC 8032 Ed25519 only. See `LIMITATIONS.md` L-003.
- **Key rotation.** No rotation path is implemented. The keypair in
  `output/keypair.txt` is the single long-lived identity. Rotation is
  a future addition (publish public key versions, verify with any).
- **Single signature per conclusion.** No threshold signatures, no
  multi-party signing. A single fleet key attests. For high-assurance
  deployments, multi-signature schemes would be needed.
- **Evidence is not itself signed.** Only the conclusion is signed;
  the per-node evidence (`results`) is checked by re-running
  `verify_party`. If an audit needs the evidence table itself to be
  sealed, that is a future addition.

## 8. References

- RFC 8032 — Ed25519 signature scheme
- ISO 17442 — Legal Entity Identifier (LEI)
- DORA — EU Regulation 2022/2554, Article 28
- BLAKE3 — cryptographic hash specification
