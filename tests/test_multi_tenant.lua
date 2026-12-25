-- tests/test_multi_tenant.lua — L-007 regression
-- Run from partyvault/ root: luajit tests/test_multi_tenant.lua
package.path = "./api/?.lua;" .. package.path
local M = require("multi_tenant")

-- first registration succeeds
local a = M.register_tenant("A", "t1")
assert(a == "t1", "first register_tenant must return the id")

-- second registration on the same id is rejected
local b = M.register_tenant("B", "t1")
assert(type(b) == "table" and b.error, "collision must return {error}")
assert(b.error == "tenant_id already registered", "wrong error message: " .. tostring(b.error))

-- first tenant survives — the overwrite must not have happened
assert(M.tenants["t1"].name == "A", "first tenant was overwritten — L-007 regressed")

-- list_tenants counts parties correctly (hash table, not sequence)
M.isolate("t1", {id = "p1", name = "x"})
M.isolate("t1", {id = "p2", name = "y"})
local list = M.list_tenants()
assert(list[1].party_count == 2, "party_count must be 2, got " .. tostring(list[1].party_count))

print("PASS: multi-tenant collision rejection, first-tenant survival, party_count")
