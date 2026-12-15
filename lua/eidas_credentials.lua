-- lua/eidas_credentials.lua
--
-- Ed25519 attestation via the Zig partyvault-crypto binary.
-- Standard Ed25519 (RFC 8032) — NOT an eIDAS qualified signature.
-- The name is historical; the mechanism is Ed25519 sign/verify.
--
-- Requires: zig/zig-out/bin/partyvault-crypto (built with `zig build`)
-- Override binary path via PARTYVAULT_CRYPTO env var if needed.

local M = {}

local BIN = os.getenv("PARTYVAULT_CRYPTO") or "./zig/zig-out/bin/partyvault-crypto"

local function write_tmp(message)
    local path = os.tmpname()
    local f = io.open(path, "wb")
    if not f then error("cannot write temp file: " .. tostring(path)) end
    f:write(message)
    f:close()
    return path
end

--- Sign a message. Returns 128-char hex signature, or nil + err string.
function M.sign(message)
    local tmp = write_tmp(message)
    local p = io.popen(BIN .. " sign < " .. tmp, "r")
    local out = p:read("*a")
    local ok = p:close()
    os.remove(tmp)
    if not ok then return nil, out end
    local sig = out:match("SIGNATURE|([0-9a-fA-F]+)")
    if not sig then return nil, "unexpected output: " .. out end
    return sig
end

--- Verify a message against a public key + signature. Returns true/false.
function M.verify(message, pub_hex, sig_hex)
    local tmp = write_tmp(message)
    local cmd = string.format("%s verify %s %s < %s", BIN, pub_hex, sig_hex, tmp)
    local p = io.popen(cmd, "r")
    local out = p:read("*a")
    p:close()
    os.remove(tmp)
    return out:match("VERIFY|OK") ~= nil
end

--- Sign a party record in canonical form (LEI|name|timestamp).
--- Returns a table suitable for storage alongside the party record.
function M.sign_party(lei, name, timestamp)
    local ts = timestamp or os.time()
    local canonical = string.format("%s|%s|%d", lei or "", name or "", ts)
    local sig = M.sign(canonical)
    if not sig then
        return { ok = false, error = "sign failed" }
    end
    return {
        ok        = true,
        signature = sig,
        message   = canonical,
        timestamp = ts,
        algorithm = "Ed25519",
        encoding  = "hex",
    }
end

--- Read the public key from output/keypair.txt (first PUBLIC: line).
function M.public_key()
    local f = io.open("output/keypair.txt", "r")
    if not f then return nil end
    local pub
    for line in f:lines() do
        pub = line:match("^PUBLIC:(.+)$") or pub
    end
    f:close()
    return pub
end

return M
