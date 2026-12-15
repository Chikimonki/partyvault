-- Fleet management for distributed party verification
--
-- Path resolution: this file lives in lua/, gleif_lookup lives in api/.
-- Resolve the repo root from this file's location so require() works
-- regardless of the caller's working directory.

local function dirname(p)
    return (p:match("^(.*)[/\\][^/\\]*$") or ".")
end

local this_file = (debug.getinfo(1, "S").source:match("@(.*)$") or "lua/fleet.lua")
local repo_root = dirname(dirname(this_file))
package.path = repo_root .. "/api/?.lua;" .. package.path
local this_file = (debug.getinfo(1, "S").source:match("@(.*)$") or "lua/fleet.lua")
local repo_root = dirname(dirname(this_file))
package.path = repo_root .. "/api/?.lua;" .. repo_root .. "/lua/?.lua;" .. package.path

-- Safe-load attestation module (only needed when attest_party is called)
local attest_ok, attest_mod = pcall(require, "eidas_credentials")
local attest = attest_ok and attest_mod or nil

local Fleet = {
    nodes = {},
    headscale_url = "http://127.0.0.1:8080",
    air_gapped = true,
    policy = "default",
}

function Fleet.register_node(node)
    Fleet.nodes[node.name] = {
        name = node.name or "Unknown",
        lei = node.lei or "?",
        headscale_ip = node.headscale_ip or "100.64.0.1",
        status = node.status or "PENDING",
        last_seen = os.time(),
        parties_verified = 0,
    }
-- =====================================================
-- Ed25519 fleet attestation (added 2026-12-14)
-- =====================================================
-- Fleet-level attestation: the fleet's keypair signs the *conclusion*
-- of a verification run (which nodes verified, at what timestamp).
-- The per-node `results` table (reasons, per-node detail) is returned
-- alongside but is NOT covered by the signature. To verify evidence,
-- re-run `Fleet.verify_party` and compare.

local function fleet_canonical_message(party_name, party_lei, verified_nodes, timestamp)
    return string.format(
        "FLEET_ATTEST|v=1|lei=%s|name=%s|verified_by=%s|ts=%d",
        party_lei or "",
        party_name or "",
        table.concat(verified_nodes, ","),
        timestamp
    )
end

--- Run verify_party, then sign a compact attestation of the outcome.
--- Returns { results = <per-node results>, attestation = <nil|table> }.
function Fleet.attest_party(party_name, party_lei)
    local results = Fleet.verify_party(party_name, party_lei)

    if not attest then
        return {
            results = results,
            attestation = nil,
            error = "eidas_credentials module not available "
                 .. "(run from partyvault/ root with lua/ on package.path)",
        }
    end

    local verified_nodes = {}
    for node_name, r in pairs(results) do
        if r.verified then
            table.insert(verified_nodes, node_name)
        end
    end
    table.sort(verified_nodes)

    local timestamp = os.time()
    local message = fleet_canonical_message(party_name, party_lei, verified_nodes, timestamp)
    local sig = attest.sign(message)
    if not sig then
        return {
            results = results,
            attestation = nil,
            error = "sign failed (is output/keypair.txt present? "
                 .. "run `partyvault-crypto keygen` first)",
        }
    end

    return {
        results = results,
        attestation = {
            message = message,
            signature = sig,
            public_key = attest.public_key(),
            timestamp = timestamp,
            verified_nodes = verified_nodes,
            algorithm = "Ed25519",
            encoding = "hex",
        },
    }
end

--- Verify an attestation returned by Fleet.attest_party.
--- Returns true, nil on success; false, "reason" on failure.
function Fleet.verify_attestation(att)
    if not attest then
        return false, "eidas_credentials module not available"
    end
    if type(att) ~= "table" then
        return false, "attestation is not a table"
    end
    if not att.message then
        return false, "missing message"
    end
    if not att.signature then
        return false, "missing signature"
    end
    if not att.public_key then
        return false, "missing public_key"
    end
    local ok = attest.verify(att.message, att.public_key, att.signature)
    if ok then
        return true, nil
    else
        return false, "signature verification failed"
    end
end

return Fleet
end

function Fleet.count_nodes()
    local count = 0
    for _ in pairs(Fleet.nodes) do count = count + 1 end
    return count
end

-- Deterministic verification. No randomness.
-- A party verifies under a node iff:
--   1. the LEI passes ISO 17442 format + checksum, and
--   2. the node's status is "ACTIVE".
-- Both conditions are reported per node in the reason field.
function Fleet.verify_party(party_name, party_lei)
    local results = {}

    local ok, GLEIFLookup = pcall(require, "gleif_lookup")
    local format_valid = false
    local format_error = "gleif_lookup module unavailable"
    if ok and GLEIFLookup and GLEIFLookup.validate_format then
        local fmt = GLEIFLookup.validate_format(party_lei)
        format_valid = fmt.valid
        format_error = fmt.error
    end

    for node_name, node in pairs(Fleet.nodes) do
        local node_active = (node.status == "ACTIVE")
        local verified = format_valid and node_active

        local reason
        if not format_valid then
            reason = "invalid LEI: " .. tostring(format_error)
        elseif not node_active then
            reason = "node not active (status: " .. tostring(node.status) .. ")"
        else
            reason = "LEI format valid, node active"
        end

        results[node_name] = {
            verified = verified,
            reason = reason,
            lei_format_valid = format_valid,
            node_status = node.status,
            party = party_name,
            lei = party_lei,
            timestamp = os.time(),
            node = node_name,
        }

        if verified then
            node.parties_verified = (node.parties_verified or 0) + 1
        end
    end

    return results
end

function Fleet.broadcast_kyc(party_name, kyc_status)
    local count = 0
    for _, node in pairs(Fleet.nodes) do
        node.last_kyc_update = {
            party = party_name,
            status = kyc_status,
            timestamp = os.time(),
        }
        count = count + 1
    end
    return { broadcast = true, nodes_updated = count }
end

function Fleet.status()
    local total = Fleet.count_nodes()
    local online = 0
    for _, node in pairs(Fleet.nodes) do
        if node.status == "ACTIVE" then online = online + 1 end
    end
    return {
        total_nodes = total,
        online_nodes = online,
        air_gapped = Fleet.air_gapped,
        headscale = Fleet.headscale_url,
    }
end

return Fleet
