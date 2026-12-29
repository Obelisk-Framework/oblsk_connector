local scriptDir = arg[0]:match('(.*/)') or './'
dofile(scriptDir .. '../../framework/tests/support/fivem_stubs.lua')

local registeredExports = {}
exports = function(name, fn)
    registeredExports[name] = fn
end

local convars = {
    oblsk_connector_token = 'test-token-123456',
    db_driver = 'mysql',
    mysql_connection_string = 'mysql://obelisk:secret@db.internal:3306/fivem',
}
GetConvar = function(name, default)
    return convars[name] or default
end
GetConvarInt = function(name, default)
    return tonumber(convars[name]) or default
end

local requests = {}
local nextStatus, nextBody = nil, nil
local suppressNextCallback = false
PerformHttpRequest = function(url, callback, method, body, headers)
    requests[#requests + 1] = { url = url, method = method, body = body, headers = headers }
    if suppressNextCallback then
        suppressNextCallback = false
    elseif nextStatus then
        local status, response = nextStatus, nextBody
        nextStatus, nextBody = nil, nil
        callback(status, response, {})
    elseif url:match('/configure$') then
        callback(200, '{"success":true}', {})
    elseif url:match('/transaction$') then
        callback(200, '{"success":true,"outcome":"committed"}', {})
    elseif url:match('/transaction/begin$') then
        callback(200, '{"id":"session-id-for-test"}', {})
    elseif url:match('/transaction/query$') then
        callback(200, '[]', {})
    elseif url:match('/transaction/finish$') then
        callback(200, '{"success":true,"outcome":"committed"}', {})
    else
        callback(200, '[]', {})
    end
end

Citizen.Wait = function() end

dofile(scriptDir .. '../server.lua')

assert(registeredExports.isReady(), 'connector should become ready after authenticated configuration')
assert(#requests == 1 and requests[1].url == 'http://127.0.0.1:3000/configure', 'init must configure the loopback sidecar')
assert(requests[1].headers.Authorization == 'Bearer test-token-123456', 'configure must authenticate')
assert(requests[1].body:find('db.internal', 1, true), 'configuration must carry the one server-owned destination')

registeredExports.executeSync('SELECT ?', { 7 })
assert(#requests == 2 and requests[2].url == 'http://127.0.0.1:3000/query', 'query must use the configured loopback sidecar')
assert(requests[2].headers.Authorization == 'Bearer test-token-123456', 'query must authenticate')
assert(not requests[2].body:find('db.internal', 1, true), 'query payload must not select a host')
assert(not requests[2].body:find('secret', 1, true), 'query payload must not carry database credentials')

-- A08: values are bound natively, never interpolated client-side.
registeredExports.executeSync("SELECT 'literal ?', ?", { "it's \\ ?" })
assert(#requests == 3, 'second query must reach the sidecar')
assert(requests[3].body:find("SELECT 'literal ?', ?", 1, true), 'query text must keep the raw placeholders and literals')
assert(requests[3].body:find('"params"', 1, true), 'values must travel as a params array')
assert(not requests[3].body:find("''", 1, true), 'no client-side SQL quote escaping may appear in the payload')

registeredExports.transactionSync({ { query = 'UPDATE accounts SET balance = ?', values = { 1 }, expectedAffectedRows = 1 } })
assert(#requests == 4 and requests[4].url == 'http://127.0.0.1:3000/transaction', 'transaction must use the configured loopback sidecar')
assert(requests[4].headers.Authorization == 'Bearer test-token-123456', 'transaction must authenticate')
assert(not requests[4].body:find('db.internal', 1, true), 'transaction payload must not select a host')
assert(not requests[4].body:find('secret', 1, true), 'transaction payload must not carry database credentials')
assert(requests[4].body:find('expectedAffectedRows', 1, true), 'transaction invariants must reach the sidecar')
assert(requests[4].body:find('"values":%[1%]', 1), 'transaction values must be bound, not interpolated')
assert(not requests[4].body:find('balance = 1', 1, true), 'no client-side interpolation may appear in transaction SQL')

local sessionId = registeredExports.beginTransactionSync()
assert(sessionId == 'session-id-for-test', 'interactive transaction must return the opaque session id')
assert(requests[5].url == 'http://127.0.0.1:3000/transaction/begin', 'interactive transaction must use the authenticated local sidecar')
assert(requests[5].headers.Authorization == 'Bearer test-token-123456', 'session creation must authenticate')
assert(requests[5].body == '{}', 'session creation must use the server-owned configured destination')

registeredExports.executeSync('SELECT value FROM accounts WHERE id = ?', { 1 }, sessionId)
assert(requests[6].url == 'http://127.0.0.1:3000/transaction/query', 'session queries must use the transaction endpoint')
assert(requests[6].headers.Authorization == 'Bearer test-token-123456', 'session queries must authenticate')
assert(requests[6].body:find('SELECT value FROM accounts WHERE id = ?', 1, true), 'session query must keep raw SQL placeholders')
assert(requests[6].body:find('"params":%[1%]', 1), 'session query values must remain parameterized')
assert(not requests[6].body:find('db.internal', 1, true), 'session query payload must not select a destination')

local sessionCommitted, sessionOutcome = registeredExports.finishTransactionSync(sessionId, true)
assert(sessionCommitted == true and sessionOutcome == 'committed', 'session finish must report confirmed commit')
assert(requests[7].url == 'http://127.0.0.1:3000/transaction/finish', 'session finish must use the transaction endpoint')
assert(requests[7].headers.Authorization == 'Bearer test-token-123456', 'session finish must authenticate')

nextStatus, nextBody = 500, '{"error":"Database query failed"}'
local httpOk, httpError = pcall(registeredExports.executeSync, 'SELECT broken')
assert(not httpOk and tostring(httpError):find('HTTP 500', 1, true), 'HTTP query errors must propagate')

nextStatus, nextBody = 200, 'not-json'
local decodeOk, decodeError = pcall(registeredExports.executeSync, 'SELECT malformed')
assert(not decodeOk and tostring(decodeError):find('invalid JSON', 1, true), 'malformed query responses must propagate')

suppressNextCallback = true
local timeoutOk, timeoutError = pcall(registeredExports.executeSync, 'SELECT timeout')
assert(not timeoutOk and tostring(timeoutError):find('timed out', 1, true), 'query timeouts must propagate')

suppressNextCallback = true
local transactionCallOk, transactionError = pcall(registeredExports.transactionSync, { 'UPDATE timeout_test SET value = 1' })
assert(not transactionCallOk, 'timed-out transaction must not return an ordinary retryable false')
assert(tostring(transactionError):find('outcome unknown', 1, true), 'timed-out transaction must raise an explicit unknown outcome')

nextStatus, nextBody = 409, '{"success":false,"outcome":"rolled_back"}'
local rolledBackOk, rolledBackOutcome = registeredExports.transactionSync({ 'UPDATE failed_test SET value = 1' })
assert(rolledBackOk == false and rolledBackOutcome == 'rolled_back', 'confirmed rollback must remain distinguishable from timeout')

print('oblsk_connector server security/error/transaction contract: passed')
