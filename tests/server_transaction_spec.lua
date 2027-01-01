local exported = {}
local pendingRequest
local scenario
local waitCalls = 0

local decodedBodies = {
    ['{"success":true}'] = { success = true },
    ['{"success":false,"outcome":"rolled_back","error":"duplicate"}'] = {
        success = false,
        outcome = 'rolled_back',
        error = 'duplicate',
    },
    ['{"success":false,"outcome":"not_started","error":"No queries provided"}'] = {
        success = false,
        outcome = 'not_started',
        error = 'No queries provided',
    },
    ['{"success":true,"outcome":"committed"}'] = {
        success = true,
        outcome = 'committed',
    },
}

json = {
    encode = function() return '{}' end,
    decode = function(body)
        local decoded = decodedBodies[body]
        if not decoded then error('invalid JSON') end
        return decoded
    end,
}

Citizen = {
    Wait = function()
        waitCalls = waitCalls + 1
        if scenario and not scenario.noCallback and not scenario.responded and waitCalls == (scenario.waitAt or 1) then
            scenario.responded = true
            pendingRequest(scenario.status, scenario.response, {}, scenario.errorData)
        end
    end,
    CreateThread = function(callback) callback() end,
}

exports = function(name, callback)
    exported[name] = callback
end

GetConvar = function(_, default) return default end
PerformHttpRequest = function(_, callback)
    pendingRequest = callback
end
print = function() end

dofile('server.lua')

local function callTransaction(requestScenario)
    scenario = requestScenario
    waitCalls = 0
    local success, outcome = exported.transactionSync({ 'SELECT 1' })
    return success, outcome, waitCalls
end

local cases = {
    {
        name = 'decodes a rollback returned in FiveM errorData',
        status = 500,
        errorData = 'HTTP 500: {"success":false,"outcome":"rolled_back","error":"duplicate"}',
        success = false,
        outcome = 'rolled_back',
    },
    {
        name = 'decodes a not-started failure returned in HTTP 400 errorData',
        status = 400,
        errorData = 'HTTP 400: {"success":false,"outcome":"not_started","error":"No queries provided"}',
        success = false,
        outcome = 'not_started',
    },
    {
        name = 'keeps an HTTP error without a JSON body unknown',
        status = 400,
        errorData = 'HTTP 400',
        success = false,
        outcome = 'unknown',
    },
    {
        name = 'keeps unparseable HTTP error data unknown',
        status = 500,
        errorData = 'HTTP 500: gateway failure',
        success = false,
        outcome = 'unknown',
    },
    {
        name = 'does not promote an HTTP error payload that claims success',
        status = 500,
        errorData = 'HTTP 500: {"success":true,"outcome":"committed"}',
        success = false,
        outcome = 'unknown',
    },
    {
        name = 'keeps transport failure unknown',
        status = 0,
        errorData = 'Failed to connect',
        success = false,
        outcome = 'unknown',
    },
    {
        name = 'uses the successful HTTP response and ignores errorData',
        status = 200,
        response = '{"success":true}',
        errorData = 'HTTP 500: {"success":false,"outcome":"rolled_back","error":"duplicate"}',
        success = true,
        outcome = 'committed',
    },
}

for _, case in ipairs(cases) do
    local success, outcome = callTransaction(case)
    assert(success == case.success, case.name .. ': unexpected success value')
    assert(outcome == case.outcome, case.name .. ': unexpected outcome ' .. tostring(outcome))
end

local success, outcome, waits = callTransaction({ noCallback = true })
assert(success == false, 'timeout must not report success')
assert(outcome == 'unknown', 'timeout must preserve an unknown outcome')
assert(waits == 400, 'timeout must stop after the existing four-second wait window')

print('server transaction callback specs passed')
