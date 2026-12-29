local MySQL = {}
local connectorAuthToken = ''
local connectorBaseUrl = 'http://127.0.0.1:3000'
local CONFIGURE_MAX_ATTEMPTS = 5
local CONFIGURE_RETRY_DELAY_MS = 1000
-- Off by default: query text (even prefixes) can contain interpolated private
-- data and belongs in logs only during active debugging.
local debugQueries = false

local function connectorHeaders()
    return {
        ['Content-Type'] = 'application/json',
        ['Authorization'] = 'Bearer ' .. connectorAuthToken,
    }
end

MySQL.config = {
    host = '127.0.0.1',
    port = 3306,
    user = 'root',
    password = '',
    database = 'fivem'
}

-- Values are never interpolated into SQL text here: the raw '?'-placeholder
-- query plus the parameter array are sent to the sidecar, which binds them
-- natively (mysql2 binary protocol / pg positional parameters). This is
-- correct under every sql_mode, including NO_BACKSLASH_ESCAPES, and keeps
-- private values out of logged query text.

local function parseConnectionString(connectionString)
    if not connectionString or connectionString == '' then
        return nil
    end

    local config = {}
    local scheme, userPass, hostPath = connectionString:match('^(%a+)://([^@]+)@(.+)$')

    local defaultPort = 3306
    if scheme == 'postgres' or scheme == 'postgresql' then
        defaultPort = 5432
    end

    if userPass then
        config.user, config.password = userPass:match('([^:]+):(.+)')
    end

    if hostPath then
        local hostPort, database = hostPath:match('([^/]+)/(.+)')
        if hostPort then
            local host, port = hostPort:match('([^:]+):?(%d*)')
            config.host = host
            config.port = tonumber(port) or defaultPort
            config.database = database
        end
    end

    return config
end

function MySQL.executeSync(query, params, transactionId)
    if not query or query == '' then
        return {}
    end

    local result = nil
    local requestError = nil
    local requestDone = false

    local endpoint = connectorBaseUrl .. '/query'
    local payload
    if transactionId then
        endpoint = connectorBaseUrl .. '/transaction/query'
        payload = json.encode({ sessionId = transactionId, query = query, params = params or {} })
    else
        payload = json.encode({
            query = query,
            params = (params and #params > 0) and params or nil,
        })
    end

    if debugQueries then
        print('[oblsk_connector] Executing query: ' .. query:sub(1, 100))
    end
    
    PerformHttpRequest(endpoint, function(statusCode, response, headers)
        if statusCode == 200 then
            local success, data = pcall(json.decode, response or '')
            if success and data ~= nil then
                result = data
            else
                requestError = 'invalid JSON response from database sidecar'
            end
        elseif statusCode == 0 then
            requestError = 'database sidecar transport failed'
        else
            requestError = 'database sidecar returned HTTP ' .. tostring(statusCode)
        end
        requestDone = true
    end, 'POST', payload, connectorHeaders())
    
    local timeout = 0
    while not requestDone and timeout < 400 do
        Citizen.Wait(10)
        timeout = timeout + 1
    end
    
    if not requestDone then
        error('[oblsk_connector] database sidecar query timed out after 4 seconds', 2)
    end
    if requestError then
        error('[oblsk_connector] ' .. requestError, 2)
    end
    if result == nil then
        error('[oblsk_connector] database sidecar returned no query result', 2)
    end

    return result
end

local Connector = {}
Connector.ready = false
local initializationComplete = false
Connector.config = MySQL.config

local function executeSync(query, params, transactionId)
    if not Connector.ready then
        error('[oblsk_connector] connector is not securely configured', 2)
    end
    if not query or query == '' then
        return {}
    end

    return MySQL.executeSync(query, params, transactionId)
end

local function beginTransactionSync()
    if not Connector.ready then return nil, 'not_started' end

    local result = nil
    local requestDone = false
    PerformHttpRequest(connectorBaseUrl .. '/transaction/begin', function(statusCode, response)
        if statusCode == 200 then
            local success, data = pcall(json.decode, response or '')
            if success and type(data) == 'table' and type(data.id) == 'string' and data.id ~= '' then
                result = data.id
            end
        end
        requestDone = true
    end, 'POST', '{}', connectorHeaders())

    local timeout = 0
    while not requestDone and timeout < 400 do
        Citizen.Wait(10)
        timeout = timeout + 1
    end

    if result then return result end
    return nil, 'not_started'
end

local function finishTransactionSync(transactionId, commit)
    if not Connector.ready or type(transactionId) ~= 'string' or transactionId == '' then
        return false, 'unknown'
    end

    local result = nil
    local requestDone = false
    PerformHttpRequest(connectorBaseUrl .. '/transaction/finish', function(statusCode, response)
        local success, data = pcall(json.decode, response or '')
        if success and type(data) == 'table' then
            result = data
        elseif statusCode == 200 then
            result = { outcome = 'unknown' }
        end
        requestDone = true
    end, 'POST', json.encode({ sessionId = transactionId, commit = commit == true }), connectorHeaders())

    local timeout = 0
    while not requestDone and timeout < 400 do
        Citizen.Wait(10)
        timeout = timeout + 1
    end

    if not requestDone or not result then return false, 'unknown' end
    if result.outcome == 'committed' then return true, 'committed' end
    if result.outcome == 'rolled_back' then return false, 'rolled_back' end
    return false, 'unknown'
end

local function execute(query, params, callback)
    if type(params) == 'function' then
        callback = params
        params = nil
    end

    Citizen.CreateThread(function()
        local result = executeSync(query, params)
        if callback then
            callback(result)
        end
    end)
end

--- Run a batch of statements atomically on a single connection.
--- Each entry may be a raw SQL string or { query = string, values = table }.
--- Statements are sent as raw '?'-placeholder queries with their parameter
--- arrays; the sidecar binds values natively and runs them inside a real
--- BEGIN/COMMIT (ROLLBACK on error) server-side.
--- @param queries table
--- @return boolean success
--- @return 'committed'|'rolled_back'|'not_started' outcome (unknown outcomes throw)
local function transactionSync(queries)
    if not Connector.ready then
        error('[oblsk_connector] connector is not securely configured', 2)
    end
    if type(queries) ~= 'table' or #queries == 0 then
        return true, 'committed'
    end

    local statements = {}
    for _, item in ipairs(queries) do
        if type(item) == 'table' then
            local values = (item.values and #item.values > 0) and item.values or nil
            statements[#statements + 1] = {
                query = item.query,
                values = values,
                expectedAffectedRows = item.expectedAffectedRows,
            }
        else
            statements[#statements + 1] = { query = tostring(item), values = nil }
        end
    end

    local result = nil
    local responseStatus = nil
    local requestDone = false

    local payload = json.encode({
        queries = statements,
    })

    print('[oblsk_connector] Executing transaction: ' .. #statements .. ' statement(s)')

    PerformHttpRequest(connectorBaseUrl .. '/transaction', function(statusCode, response, headers)
        responseStatus = statusCode
        local success, data = pcall(json.decode, response or '')
        if success and type(data) == 'table' then
            result = data
        elseif statusCode ~= 0 then
            print('[oblsk_connector] Transaction returned an invalid response (HTTP ' .. tostring(statusCode) .. ')')
        end
        requestDone = true
    end, 'POST', payload, connectorHeaders())

    local timeout = 0
    while not requestDone and timeout < 400 do
        Citizen.Wait(10)
        timeout = timeout + 1
    end

    if not requestDone then
        error('[oblsk_connector] transaction outcome unknown after sidecar timeout; do not retry automatically', 2)
    end
    if type(result) ~= 'table' then
        error('[oblsk_connector] transaction outcome unknown after invalid sidecar response; do not retry automatically', 2)
    end
    if responseStatus == 200 and result.success == true and result.outcome == 'committed' then
        return true, 'committed'
    end
    if result.outcome == 'rolled_back' or result.outcome == 'not_started' then
        return false, result.outcome
    end

    error('[oblsk_connector] transaction outcome unknown; sidecar could not confirm commit or rollback; do not retry automatically', 2)
end

local function configureSidecar()
    local result = nil
    local requestDone = false
    local responseStatus = nil
    local payload = json.encode(MySQL.config)

    PerformHttpRequest(connectorBaseUrl .. '/configure', function(statusCode, response)
        responseStatus = statusCode
        if statusCode == 200 then
            local success, data = pcall(json.decode, response or '')
            if success and data and data.success == true then
                result = true
            end
        elseif statusCode ~= 0 then
            print('[oblsk_connector] Configuration HTTP Error ' .. statusCode .. ': ' .. (response or 'No response'))
        end
        requestDone = true
    end, 'POST', payload, connectorHeaders())

    local timeout = 0
    while not requestDone and timeout < 400 do
        Citizen.Wait(10)
        timeout = timeout + 1
    end

    if not requestDone then
        print('[oblsk_connector] Configuration request timed out after 4 seconds')
    end

    return result == true, responseStatus
end

--- Retry only transport failures, timeouts, and HTTP 503 responses. Other
--- HTTP statuses stop immediately; Connector.ready remains false until success.
local function configureSidecarWithRetry()
    for attempt = 1, CONFIGURE_MAX_ATTEMPTS do
        local configured, statusCode = configureSidecar()
        if configured then return true end

        local retryable = statusCode == nil or statusCode == 0 or statusCode == 503
        if not retryable or attempt == CONFIGURE_MAX_ATTEMPTS then
            return false
        end

        print(('[oblsk_connector] Database configuration unsuccessful (HTTP %s); retrying startup (%d/%d) in %d ms')
            :format(tostring(statusCode or 'timeout'), attempt + 1, CONFIGURE_MAX_ATTEMPTS, CONFIGURE_RETRY_DELAY_MS))
        Citizen.Wait(CONFIGURE_RETRY_DELAY_MS)
    end

    return false
end

local function init()
    connectorAuthToken = GetConvar('oblsk_connector_token', '')
    if #connectorAuthToken < 16 then
        print('[oblsk_connector] FATAL: oblsk_connector_token must match the sidecar authentication token and be at least 16 characters')
        return false
    end

    debugQueries = GetConvar('oblsk_connector_debug', '0') == '1'

    local connectorPort = GetConvarInt('oblsk_connector_port', 3000)
    connectorBaseUrl = 'http://127.0.0.1:' .. tostring(connectorPort)

    MySQL.config.driver = GetConvar('db_driver', 'mysql')
    Connector.config.driver = MySQL.config.driver

    -- The hardcoded top-of-file default (3306) is MySQL-shaped; if the
    -- driver is postgres and nothing below overrides the port, fall back
    -- to postgres' own default instead of silently staying on 3306.
    if (MySQL.config.driver == 'postgres' or MySQL.config.driver == 'postgresql') and MySQL.config.port == 3306 then
        MySQL.config.port = 5432
        Connector.config.port = 5432
    end

    local connectionString = GetConvar('mysql_connection_string', '')

    if connectionString ~= '' then
        local parsed = parseConnectionString(connectionString)
        if parsed then
            for k, v in pairs(parsed) do
                if v and v ~= '' then
                    MySQL.config[k] = v
                    Connector.config[k] = v
                end
            end
        end
    end

    if not configureSidecarWithRetry() then
        print('[oblsk_connector] FATAL: could not securely configure the local database sidecar')
        return false
    end

    Connector.ready = true

    print('[oblsk_connector] ✓ Using authenticated local sidecar')
    print('[oblsk_connector] Config: ' .. MySQL.config.user .. '@' .. MySQL.config.host .. ':' .. MySQL.config.port .. '/' .. MySQL.config.database)
    return true
end

exports('executeSync', executeSync)
exports('execute', execute)
exports('transactionSync', transactionSync)
exports('beginTransactionSync', beginTransactionSync)
exports('finishTransactionSync', finishTransactionSync)
exports('isReady', function()
    while not initializationComplete do
        Citizen.Wait(0)
    end
    return Connector.ready
end)

local initOk, initResult = pcall(init)
initializationComplete = true
if not initOk then
    error(initResult, 0)
end
