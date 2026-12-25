-- Multi-tenant production deployment (v9.0)
-- Tenant isolation for multiple financial institutions

local MultiTenant = {
    tenants = {},
}

function MultiTenant.register_tenant(name, tenant_id)
    -- L-007: reject a duplicate tenant_id — silent overwrite would clobber
    -- another institution's data
    if MultiTenant.tenants[tenant_id] then
        return { error = "tenant_id already registered" }
    end

    MultiTenant.tenants[tenant_id] = {
        name = name,
        parties = {},
        api_keys = {},
        rate_limits = {},
    }
    return tenant_id
end

function MultiTenant.isolate(tenant_id, party_data)
    if not MultiTenant.tenants[tenant_id] then
        return { error = "Unknown tenant" }
    end

    MultiTenant.tenants[tenant_id].parties[party_data.id] = party_data
    return { status = "ISOLATED", tenant = tenant_id }
end

function MultiTenant.list_tenants()
    local result = {}
    for tenant_id, tenant in pairs(MultiTenant.tenants) do
        local count = 0
        for _ in pairs(tenant.parties) do count = count + 1 end
        table.insert(result, {
            tenant_id = tenant_id,
            name = tenant.name,
            party_count = count
        })
    end
    return result
end

return MultiTenant
