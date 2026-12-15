-- tests/test_fleet_attestation.lua
-- Run from partyvault/ root:
--   luajit tests/test_fleet_attestation.lua
--
-- Requires: output/keypair.txt exists (run `partyvault-crypto keygen` once)

package.path = "./lua/?.lua;" .. package.path

local Fleet = require("fleet")
local attest = require("eidas_credentials")

-- Register two nodes so verify_party has something to iterate over
Fleet.register_node({
    name = "node-a", lei = "5493001KJTIIGC8Y1R12",
    headscale_ip = "100.64.0.2", status = "ACTIVE",
})
Fleet.register_node({
    name = "node-b", lei = "5493001KJTIIGC8Y1R12",
    headscale_ip = "100.64.0.3", status = "ACTIVE",
})

-- 1. Attest a party (valid 20-char LEI; checksum may or may not pass depending on gleif_lookup)
local out = Fleet.attest_party("Test Party", "5493001KJTIIGC8Y1R12")
assert(out.attestation, "attestation must be present: " .. tostring(out.error))
assert(#out.attestation.signature == 128, "signature must be 128 hex chars")
assert(#out.attestation.public_key == 64, "public_key must be 64 hex chars")
assert(out.attestation.algorithm == "Ed25519", "algorithm must be Ed25519")

print("verified_by:", table.concat(out.attestation.verified_nodes, ",") ~= ""
      and table.concat(out.attestation.verified_nodes, ",") or "(none)")
print("message:   ", out.attestation.message)
print("signature: ", out.attestation.signature)
print("public_key:", out.attestation.public_key)

-- 2. Roundtrip — must verify
local ok, err = Fleet.verify_attestation(out.attestation)
assert(ok, "attestation must verify: " .. tostring(err))

-- 3. Tampered message — must fail
local tampered = {
    message   = out.attestation.message .. " TAMPERED",
    signature = out.attestation.signature,
    public_key = out.attestation.public_key,
}
local ok2, err2 = Fleet.verify_attestation(tampered)
assert(not ok2, "tampered message must not verify: " .. tostring(err2))

-- 4. Tampered signature — must fail
local tampered_sig = {
    message   = out.attestation.message,
    signature = "0" .. out.attestation.signature:sub(2),
    public_key = out.attestation.public_key,
}
local ok3, err3 = Fleet.verify_attestation(tampered_sig)
assert(not ok3, "tampered signature must not verify: " .. tostring(err3))

-- 5. Determinism — same message, same signature
local sig2 = attest.sign(out.attestation.message)
assert(out.attestation.signature == sig2, "same message must produce same signature")

print("PASS: fleet attestation roundtrip, tamper rejection, determinism")
