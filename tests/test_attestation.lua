-- tests/test_attestation.lua
-- Run from partyvault/ root:
--   luajit tests/test_attestation.lua

package.path = "./lua/?.lua;" .. package.path
local att = require("eidas_credentials")

local function assert_eq(a, b, msg)
    if a ~= b then error((msg or "mismatch") .. ": " .. tostring(a) .. " ~= " .. tostring(b)) end
end

-- 1. Sign a party message, verify it round-trips
local msg = "LEI|5493001KJTIIGC8Y1R12|Herausgebergemeinschaft"
local sig = att.sign(msg)
print("sig:", sig)
assert(sig and #sig == 128, "sig must be 128 hex chars")

local pub = att.public_key()
print("pub:", pub)
assert(pub and #pub == 64, "pub must be 64 hex chars")

assert(att.verify(msg, pub, sig) == true, "verify must pass for original message")
assert(att.verify(msg .. " TAMPERED", pub, sig) == false, "verify must fail for tampered message")

-- 2. Determinism: same input -> same signature
local sig2 = att.sign(msg)
assert_eq(sig, sig2, "same message must produce same signature")

-- 3. sign_party helper returns a complete attestation table
local att_out = att.sign_party("5493001KJTIIGC8Y1R12", "Herausgebergemeinschaft", 1734000000)
assert(att_out.ok == true, "sign_party must succeed")
assert(#att_out.signature == 128, "sign_party signature must be 128 hex")
assert(att_out.algorithm == "Ed25519", "algorithm must be Ed25519")
assert(att.verify(att_out.message, pub, att_out.signature) == true, "sign_party output must verify")

print("PASS: attestation roundtrip, tamper rejection, determinism, sign_party")
