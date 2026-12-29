local scriptDir = arg[0]:match('(.*/)') or './'
Citizen = {}
json = {
    encode = function() return '{}' end,
    decode = function(raw)
        if raw == '{"success":true}' then return { success = true } end
        return { error = 'unavailable' }
    end,
}

local function runScenario(configureStatuses, probeReadinessDuringStartup)
    local registeredExports = {}
    local requests = {}
    local waits = {}
    local statuses = { table.unpack(configureStatuses) }

    exports = function(name, fn)
        registeredExports[name] = fn
    end

    local convars = {
        oblsk_connector_token = 'test-token-123456',
        db_driver = 'mysql',
        mysql_connection_string = 'mysql://obelisk:secret@db.internal:3306/fivem',
    }
    GetConvar = function(name, default) return convars[name] or default end
    GetConvarInt = function(name, default) return tonumber(convars[name]) or default end

    PerformHttpRequest = function(url, callback, method, body, headers)
        requests[#requests + 1] = { url = url, method = method, body = body, headers = headers }
        if url:match('/configure$') then
            local status = table.remove(statuses, 1) or 200
            local response = status == 200 and '{"success":true}' or '{"error":"unavailable"}'
            callback(status, response, {})
        else
            callback(200, '[]', {})
        end
    end

    Citizen.Wait = function(ms)
        waits[#waits + 1] = ms
        coroutine.yield(ms)
    end

    local initThread = coroutine.create(function() dofile(scriptDir .. '../server.lua') end)
    local readyWhileStarting
    if probeReadinessDuringStartup then
        local started, firstDelay = coroutine.resume(initThread)
        assert(started and firstDelay == 1000, 'initialization should pause for its first bounded retry')

        local readyThread = coroutine.create(function() return registeredExports.isReady() end)
        local waiting, pollDelay = coroutine.resume(readyThread)
        assert(waiting and pollDelay == 0 and coroutine.status(readyThread) == 'suspended',
            'isReady must wait while initialization retries instead of returning false')

        local resumed, secondDelay = coroutine.resume(initThread)
        assert(resumed and secondDelay == 1000, 'initialization should pause for the second retry')
        local stillWaiting, nextPollDelay = coroutine.resume(readyThread)
        assert(stillWaiting and nextPollDelay == 0 and coroutine.status(readyThread) == 'suspended',
            'isReady must keep waiting until initialization finishes')

        local finished, finishError = coroutine.resume(initThread)
        assert(finished and coroutine.status(initThread) == 'dead', finishError)
        local ready, readyResult = coroutine.resume(readyThread)
        assert(ready and readyResult == true and coroutine.status(readyThread) == 'dead',
            'isReady should return true once the authenticated configure succeeds')
        readyWhileStarting = readyResult
    else
        while coroutine.status(initThread) ~= 'dead' do
            local resumed, resumeError = coroutine.resume(initThread)
            assert(resumed, resumeError)
        end
    end

    return registeredExports, requests, waits, readyWhileStarting
end

local exportsAfterRetry, requestsAfterRetry, waitsAfterRetry, readyWhileStarting = runScenario({ 0, 503, 200 }, true)
assert(exportsAfterRetry.isReady(), 'transient sidecar and database-unavailable responses should recover')
assert(#requestsAfterRetry == 3, 'configuration should retry after transport failure and HTTP 503')
assert(readyWhileStarting == true, 'a concurrent readiness check should receive the final successful state')
assert(#waitsAfterRetry == 4 and waitsAfterRetry[1] == 1000 and waitsAfterRetry[2] == 0
    and waitsAfterRetry[3] == 1000 and waitsAfterRetry[4] == 0,
    'startup retries and concurrent readiness polling should use their expected waits')
assert(requestsAfterRetry[1].headers.Authorization == 'Bearer test-token-123456', 'retry must keep the sidecar authorization header')

local exportsAfterAuthFailure, authRequests, authWaits = runScenario({ 401, 200 })
assert(not exportsAfterAuthFailure.isReady(), 'authentication failure must not mark the connector ready')
assert(#authRequests == 1 and #authWaits == 0, 'permanent authorization failures must not retry')
local queryOk, queryError = pcall(exportsAfterAuthFailure.executeSync, 'SELECT 1')
assert(not queryOk and tostring(queryError):find('not securely configured', 1, true), 'queries must remain gated after configuration failure')
assert(#authRequests == 1, 'a gated query must not contact the sidecar')

local exportsAfterExhaustion, exhaustedRequests, exhaustedWaits = runScenario({ 503, 503, 503, 503, 503 })
assert(not exportsAfterExhaustion.isReady(), 'exhausted startup retries must leave the connector unready')
assert(#exhaustedRequests == 5, 'startup configuration attempts must be capped at five')
assert(#exhaustedWaits == 4, 'startup retries should pause only between attempts')

local exportsAfterInitError = {}
exports = function(name, fn)
    exportsAfterInitError[name] = fn
end
GetConvar = function() error('injected init failure') end
GetConvarInt = function(_, default) return default end
PerformHttpRequest = function() error('configuration should not run after the injected failure') end
Citizen.Wait = function(ms) coroutine.yield(ms) end

local failedInitThread = coroutine.create(function() dofile(scriptDir .. '../server.lua') end)
local loaded, initError = coroutine.resume(failedInitThread)
assert(not loaded and tostring(initError):find('injected init failure', 1, true),
    'initialization exceptions should still surface to the resource loader')
assert(coroutine.status(failedInitThread) == 'dead', 'failed initialization should finish its coroutine')
assert(exportsAfterInitError.isReady() == false,
    'isReady must resolve false after an initialization exception instead of waiting forever')

print('oblsk_connector startup readiness retry contract: 4/4 passed')
