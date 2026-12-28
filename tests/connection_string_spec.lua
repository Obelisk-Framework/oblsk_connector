local scriptDir = arg[0]:match('(.*/)') or './'

local function runConnectionString(connectionString, driver)
    local registeredExports = {}
    local requestPayload
    local encodedPayload

    json = {
        encode = function(value)
            encodedPayload = value
            return 'encoded-request'
        end,
        decode = function() return {} end,
    }
    exports = function(name, fn) registeredExports[name] = fn end
    GetConvar = function(name, default)
        if name == 'mysql_connection_string' then return connectionString end
        if name == 'db_driver' then return driver or default end
        return default
    end
    Citizen = { Wait = function() error('unexpected connector wait') end }
    PerformHttpRequest = function(_, callback, _, body)
        assert(body == 'encoded-request', 'query should send the JSON encoded payload')
        requestPayload = encodedPayload
        callback(200, '{}', {})
    end

    dofile(scriptDir .. '../server.lua')
    registeredExports.executeSync('SELECT 1')
    return requestPayload
end

local escaped = runConnectionString(
    'mysql://app%40service:p%3A%2F%2Fss%40word@db:3307/fivem', 'mysql')
assert(escaped.user == 'app@service', 'username delimiters should be percent-decoded')
assert(escaped.password == 'p://ss@word', 'password delimiters should be percent-decoded')
assert(escaped.host == 'db' and escaped.port == 3307 and escaped.database == 'fivem',
    'connection target and explicit port should remain intact')

local emptyPassword = runConnectionString('mysql://app:@db/fivem', 'mysql')
assert(emptyPassword.user == 'app', 'username should be preserved with an empty password')
assert(emptyPassword.password == '', 'an explicit empty password should not be ignored')
assert(emptyPassword.port == 3306, 'MySQL should keep its default port')

local postgres = runConnectionString('postgres://app:secret@db/fivem', 'postgres')
assert(postgres.driver == 'postgres', 'db_driver should remain the connector driver source')
assert(postgres.port == 5432, 'Postgres should keep its default port')

print('connector connection string contract: 3/3 passed')
