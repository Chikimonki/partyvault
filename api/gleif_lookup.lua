-- GLEIF LEI lookup (v7.1) — real ISO 17442 validation
-- Optional online mode for live LEI validation against the GLEIF API
-- Air-gapped by default: offline mode performs format/checksum validation
-- only, which is a real check, not a stub.

local json_mod = nil
do
    local ok, mod = pcall(require, "json")
    if ok then json_mod = mod end
end

local GLEIFLookup = {
    enabled = false,  -- Air-gapped by default
    base_url = "https://api.gleif.org/api/v1/lei-records/",
    cache = {},
    timeout_seconds = 10,
}

function GLEIFLookup.enable()
    GLEIFLookup.enabled = true
    print("GLEIF lookup enabled (online mode)")
end

function GLEIFLookup.disable()
    GLEIFLookup.enabled = false
    print("GLEIF lookup disabled (offline mode)")
end

-- ISO 17442 mod-97-10 checksum validation.
-- The LEI is 20 chars: 18 alphanumeric + 2 check digits.
-- Convert letters to two-digit numbers (A=10, ..., Z=35),
-- then the whole string mod 97 must equal 1.
local function validate_lei_checksum(lei)
    if type(lei) ~= "string" then return false, "not a string" end
    if #lei ~= 20 then return false, "wrong length (" .. #lei .. ", expected 20)" end
    if not lei:match("^[A-Z0-9]+$") then
        return false, "invalid characters (expected A-Z, 0-9)"
    end

    local numeric = {}
    for i = 1, 20 do
        local c = lei:sub(i, i)
        if c:match("%d") then
            numeric[#numeric + 1] = c
        else
            -- A=10, B=11, ..., Z=35
            numeric[#numeric + 1] = tostring(string.byte(c) - 55)
        end
    end
    local digits = table.concat(numeric)

    local rem = 0
    for i = 1, #digits do
        rem = (rem * 10 + tonumber(digits:sub(i, i))) % 97
    end

    if rem ~= 1 then
        return false, "checksum failure (mod-97 = " .. rem .. ", expected 1)"
    end
    return true
end

-- Public: format-only validation, always available (air-gapped safe)
function GLEIFLookup.validate_format(lei)
    local ok, err = validate_lei_checksum(lei)
    return {
        lei = lei,
        valid = ok,
        error = err,
        note = "ISO 17442 format and checksum",
    }
end

-- Public: online lookup via GLEIF API. Falls back gracefully.
function GLEIFLookup.lookup(lei)
    if not GLEIFLookup.enabled then
        return {
            status = "OFFLINE",
            note = "Air-gapped mode — format validation only",
            format = GLEIFLookup.validate_format(lei),
        }
    end

    -- Format check first (cheap, no network)
    local fmt = GLEIFLookup.validate_format(lei)
    if not fmt.valid then
        return {
            status = "INVALID_FORMAT",
            error = fmt.error,
            lei = lei,
        }
    end

    if GLEIFLookup.cache[lei] then
        return GLEIFLookup.cache[lei]
    end

    -- Real HTTP GET via curl (available on all POSIX systems)
    local url = GLEIFLookup.base_url .. lei
    local cmd = string.format(
        "curl -s -f -m %d -H 'Accept: application/vnd.api+json' %q 2>/dev/null",
        GLEIFLookup.timeout_seconds, url)
    local handle = io.popen(cmd)
    if not handle then
        return { status = "ERROR", error = "cannot spawn curl", lei = lei }
    end
    local body = handle:read("*a")
    handle:close()

    if not body or #body == 0 then
        return {
            status = "NOT_FOUND",
            lei = lei,
            note = "GLEIF returned no data (LEI may not exist)",
        }
    end

    -- Parse JSON if json module available
    local legal_name, reg_status
    if json_mod and json_mod.decode then
        local ok, data = pcall(json_mod.decode, body)
        if ok and data and data.data and data.data.attributes then
            local attrs = data.data.attributes
            if attrs.entity and attrs.entity.legalName then
                legal_name = attrs.entity.legalName.name
            end
            if attrs.registration and attrs.registration.status then
                reg_status = attrs.registration.status
            end
        end
    end

    -- Fall back to string matching if json parse failed
    if not legal_name then
        legal_name = body:match('"legalName"%s*:%s*{%s*"name"%s*:%s*"([^"]*)"')
    end
    if not reg_status then
        reg_status = body:match('"registration"%s*:%s*{[^}]-"status"%s*:%s*"([^"]*)"')
    end

    if not legal_name then
        return {
            status = "ERROR",
            error = "unparseable GLEIF response",
            lei = lei,
            raw_size = #body,
        }
    end

    local result = {
        lei = lei,
        status = reg_status or "UNKNOWN",
        legal_name = legal_name,
        registered_at = "GLEIF",
        format = fmt,
    }

    GLEIFLookup.cache[lei] = result
    return result
end

function GLEIFLookup.clear_cache()
    GLEIFLookup.cache = {}
end

return GLEIFLookup
