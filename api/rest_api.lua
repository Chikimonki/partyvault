-- REST API for PartyVault (v7.0)
-- OpenResty + LuaJIT HTTP endpoints

local RestAPI = {
    routes = {},
}

-- Health check
RestAPI.routes["/health"] = function()
    return {status = "healthy", version = "7.0"}
end

-- Party lookup by ID
RestAPI.routes["/party/:id"] = function(params)
    local party_id = params.id
    -- In production: query SQLite/PostgreSQL
    return {
        party_id = party_id,
        status = "found",
        trust_score = 100,
    }
end

-- Party verification endpoint — real pipeline, no hardcoded constants
RestAPI.routes["/verify"] = function(params)
    local party_name = params.name or "Unknown"
    local lei = params.lei or ""

    local ok, GLEIFLookup = pcall(require, "gleif_lookup")
    if not ok then
        return {
            party_name = party_name,
            lei = lei,
            verification_status = "ERROR",
            trust_score = 0,
            error = "gleif_lookup module not available",
        }
    end

    local format = GLEIFLookup.validate_format(lei)

    local lookup = nil
    if GLEIFLookup.enabled then
        lookup = GLEIFLookup.lookup(lei)
    end

    local trust_score = 0
    if format.valid then trust_score = trust_score + 50 end
    if lookup and (lookup.status == "ACTIVE" or lookup.status == "ISSUED") then
        trust_score = trust_score + 40
    end
    if lookup and lookup.legal_name then
        trust_score = trust_score + 10
    end

    local verification_status
    if not format.valid then
        verification_status = "INVALID_LEI"
    elseif lookup and (lookup.status == "ACTIVE" or lookup.status == "ISSUED") then
        verification_status = "LEI_VERIFIED"
    else
        verification_status = "FORMAT_VERIFIED"
    end

    return {
        party_name = party_name,
        lei = lei,
        lei_format_valid = format.valid,
        lei_format_error = format.error,
        gleif_status = lookup and lookup.status or "OFFLINE",
        gleif_legal_name = lookup and lookup.legal_name,
        verification_status = verification_status,
        trust_score = trust_score,
        note = "Trust score derived from LEI format validity and optional GLEIF lookup. Not a sanctions or PEP check.",
    }
end

-- Fleet status
RestAPI.routes["/fleet"] = function()
    local Fleet = require("fleet")
    return Fleet.status()
end

return RestAPI
