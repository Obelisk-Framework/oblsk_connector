'use strict';

const crypto = require('node:crypto');
const http = require('node:http');
const mysql = require('mysql2/promise');
const { Pool: PgPool } = require('pg');
const { TransactionSessions } = require('./transaction-sessions');

const DEFAULT_HOST = '127.0.0.1';
const DEFAULT_PORT = 3000;
const DEFAULT_MAX_BODY_BYTES = 1024 * 1024;
const SUPPORTED_DRIVERS = new Set(['mysql', 'postgres']);

function safeTokenEqual(actual, expected) {
    const actualBuffer = Buffer.from(actual || '', 'utf8');
    const expectedBuffer = Buffer.from(expected || '', 'utf8');
    return actualBuffer.length === expectedBuffer.length
        && crypto.timingSafeEqual(actualBuffer, expectedBuffer);
}

function validateConfig(payload) {
    const driver = payload.driver || 'mysql';
    if (!SUPPORTED_DRIVERS.has(driver)) {
        throw new Error(`Unsupported database driver: ${driver}`);
    }

    for (const key of ['host', 'user', 'database']) {
        if (typeof payload[key] !== 'string' || payload[key].length === 0) {
            throw new Error(`Database config requires ${key}`);
        }
    }

    const port = Number(payload.port || (driver === 'postgres' ? 5432 : 3306));
    if (!Number.isInteger(port) || port < 1 || port > 65535) {
        throw new Error('Database config requires a valid port');
    }

    return Object.freeze({
        driver,
        host: payload.host,
        port,
        user: payload.user,
        password: typeof payload.password === 'string' ? payload.password : '',
        database: payload.database,
    });
}

function sameConfig(left, right) {
    if (!left || !right) return false;
    return ['driver', 'host', 'port', 'user', 'password', 'database']
        .every((key) => left[key] === right[key]);
}

// Rewrite `?` placeholders as PostgreSQL `$n` positional parameters.
// SQL-aware: placeholders inside single-quoted strings (with '' escapes),
// quoted identifiers ("..." / `...`), -- and /* */ comments, and $tag$
// dollar-quoted bodies are left untouched, as are the JSONB operators
// `?|` and `?&`. A bare `?` used as the JSONB key-exists operator cannot
// be distinguished from a placeholder; use jsonb_exists() for that.
function toPositionalParams(query) {
    let out = '';
    let param = 0;
    let i = 0;
    const n = query.length;
    while (i < n) {
        const ch = query[i];

        if (ch === "'" || ch === '"' || ch === '`') {
            // PostgreSQL E'...' escape strings treat backslash as an escape
            // prefix (E'can\'t'), so a quote after a backslash does not
            // terminate the literal. A plain '...' literal (default
            // standard_conforming_strings) keeps backslashes literal.
            const escapeString = ch === "'"
                && i > 0
                && /[Ee]/.test(query[i - 1])
                && (i - 1 === 0 || !/[A-Za-z0-9_$]/.test(query[i - 2]));
            let j = i + 1;
            while (j < n) {
                if (escapeString && query[j] === '\\') {
                    j += 2;
                    continue;
                }
                if (query[j] === ch) {
                    if (query[j + 1] === ch) { j += 2; continue; }
                    break;
                }
                j += 1;
            }
            out += query.slice(i, Math.min(j + 1, n));
            i = j + 1;
            continue;
        }

        if (ch === '-' && query[i + 1] === '-') {
            const j = query.indexOf('\n', i);
            const end = j === -1 ? n : j;
            out += query.slice(i, end);
            i = end;
            continue;
        }

        if (ch === '/' && query[i + 1] === '*') {
            let j = query.indexOf('*/', i + 2);
            j = j === -1 ? n : j + 2;
            out += query.slice(i, j);
            i = j;
            continue;
        }

        if (ch === '$') {
            const tag = /^\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/.exec(query.slice(i));
            if (tag) {
                let j = query.indexOf(tag[0], i + tag[0].length);
                j = j === -1 ? n : j + tag[0].length;
                out += query.slice(i, j);
                i = j;
                continue;
            }
        }

        if (ch === '?') {
            if (query[i + 1] === '|' || query[i + 1] === '&') {
                out += ch;
                i += 1;
                continue;
            }
            param += 1;
            out += `$${param}`;
            i += 1;
            continue;
        }

        out += ch;
        i += 1;
    }
    return out;
}

function assertExpectedAffectedRows(item, result) {
    if (typeof item !== 'object' || item === null || item.expectedAffectedRows === undefined) return;
    const expected = Number(item.expectedAffectedRows);
    if (!Number.isInteger(expected) || expected < 0) {
        throw new Error('Invalid expectedAffectedRows transaction invariant');
    }
    const actual = Number(result.rowCount ?? result.affectedRows ?? 0);
    if (actual !== expected) {
        throw new Error(`Transaction invariant failed: expected ${expected} affected row(s), got ${actual}`);
    }
}

function createConnectorServer({
    mysqlModule = mysql,
    PgPoolClass = PgPool,
    authToken = process.env.OBELISK_CONNECTOR_TOKEN || '',
    maxBodyBytes = Number(process.env.OBELISK_CONNECTOR_MAX_BODY_BYTES) || DEFAULT_MAX_BODY_BYTES,
} = {}) {
    if (typeof authToken !== 'string' || authToken.length < 16) {
        throw new Error('OBELISK_CONNECTOR_TOKEN must be an authentication token of at least 16 characters');
    }
    if (!Number.isInteger(maxBodyBytes) || maxBodyBytes < 1) {
        throw new Error('Connector max body size must be a positive integer');
    }

    let databaseConfig = null;
    let poolPromise = null;

    async function getPool() {
        if (!databaseConfig) {
            throw new Error('Connector has not been configured');
        }
        if (!poolPromise) {
            poolPromise = Promise.resolve(databaseConfig.driver === 'postgres'
                ? new PgPoolClass({
                    host: databaseConfig.host,
                    user: databaseConfig.user,
                    password: databaseConfig.password,
                    database: databaseConfig.database,
                    port: databaseConfig.port,
                    max: 10,
                })
                : mysqlModule.createPool({
                    host: databaseConfig.host,
                    user: databaseConfig.user,
                    password: databaseConfig.password,
                    database: databaseConfig.database,
                    port: databaseConfig.port,
                    waitForConnections: true,
                    connectionLimit: 10,
                    queueLimit: 0,
                    supportBigNumbers: true,
                    bigNumberStrings: true,
                }));

            const pool = await poolPromise;
            if (databaseConfig.driver === 'postgres' && typeof pool.on === 'function') {
                pool.on('error', (error) => console.error('[oblsk_connector] idle database client error:', error.message));
            }
        }
        return poolPromise;
    }

    const transactionSessions = new TransactionSessions({
        getPool: async () => getPool(),
        toPositionalParams,
    });

    async function verifyDatabaseConnection() {
        const pool = await getPool();
        if (databaseConfig.driver === 'postgres') {
            const client = await pool.connect();
            try {
                await client.query('SELECT 1');
            } finally {
                client.release();
            }
            return;
        }

        const connection = await pool.getConnection();
        try {
            await connection.query('SELECT 1');
        } finally {
            connection.release();
        }
    }

    async function resetDatabaseConfiguration() {
        const failedPool = poolPromise;
        databaseConfig = null;
        poolPromise = null;
        if (failedPool) {
            try {
                const pool = await failedPool;
                await pool.end();
            } catch (_error) {
                // Pool creation itself failed, so there is nothing to close.
            }
        }
    }

    function sendJson(res, status, payload) {
        if (res.writableEnded) return;
        res.writeHead(status, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(payload));
    }

    function isAuthorized(req) {
        const header = req.headers.authorization || '';
        const match = header.match(/^Bearer (.+)$/);
        return Boolean(match && safeTokenEqual(match[1], authToken));
    }

    function readJsonBody(req, res, callback) {
        const declaredLength = Number(req.headers['content-length']);
        if (Number.isFinite(declaredLength) && declaredLength > maxBodyBytes) {
            req.resume();
            sendJson(res, 413, { error: 'Request body too large' });
            return;
        }

        let body = '';
        let bytes = 0;
        let tooLarge = false;
        req.setEncoding('utf8');
        req.on('data', (chunk) => {
            bytes += Buffer.byteLength(chunk);
            if (bytes > maxBodyBytes) {
                tooLarge = true;
                body = '';
                return;
            }
            if (!tooLarge) body += chunk;
        });
        req.on('end', () => {
            if (tooLarge) {
                sendJson(res, 413, { error: 'Request body too large' });
                return;
            }
            try {
                callback(JSON.parse(body));
            } catch (_error) {
                sendJson(res, 400, { error: 'Invalid JSON body' });
            }
        });
        req.on('error', () => sendJson(res, 400, { error: 'Invalid request body' }));
    }

    const server = http.createServer((req, res) => {
        if (req.url === '/health' && req.method === 'GET') {
            sendJson(res, 200, { status: 'ok', configured: databaseConfig !== null });
            return;
        }

        if (!isAuthorized(req)) {
            req.resume();
            sendJson(res, 401, { error: 'Unauthorized' });
            return;
        }

        if (req.method === 'POST' && req.url === '/configure') {
            readJsonBody(req, res, async (payload) => {
                let requestedConfig;
                try {
                    requestedConfig = validateConfig(payload);
                } catch (error) {
                    sendJson(res, 400, { error: error.message });
                    return;
                }

                if (databaseConfig && !sameConfig(databaseConfig, requestedConfig)) {
                    sendJson(res, 409, { error: 'Connector is already configured; restart it to change destinations' });
                    return;
                }

                databaseConfig = databaseConfig || requestedConfig;
                try {
                    await verifyDatabaseConnection();
                    sendJson(res, 200, { success: true, driver: databaseConfig.driver });
                } catch (error) {
                    console.error('[oblsk_connector] database connection failed:', error.message);
                    await resetDatabaseConfiguration();
                    sendJson(res, 503, { error: 'Database connection failed' });
                }
            });
            return;
        }

        if (req.method === 'POST' && req.url === '/query') {
            readJsonBody(req, res, async (payload) => {
                try {
                    if (!databaseConfig) {
                        sendJson(res, 503, { error: 'Connector is not configured' });
                        return;
                    }
                    if (typeof payload.query !== 'string' || payload.query.length === 0) {
                        sendJson(res, 400, { error: 'No query provided' });
                        return;
                    }

                    const pool = await getPool();
                    if (databaseConfig.driver === 'postgres') {
                        const values = Array.isArray(payload.params) ? payload.params : [];
                        const result = await pool.query(toPositionalParams(payload.query), values);
                        if (/^\s*(INSERT|UPDATE|DELETE)/i.test(payload.query)) {
                            const rawInsertId = result.rows.length > 0 ? Object.values(result.rows[0])[0] : 0;
                            const numericInsertId = Number(rawInsertId);
                            sendJson(res, 200, {
                                insertId: Number.isSafeInteger(numericInsertId) ? numericInsertId : rawInsertId,
                                affectedRows: result.rowCount || 0,
                            });
                        } else {
                            sendJson(res, 200, result.rows);
                        }
                        return;
                    }

                    const connection = await pool.getConnection();
                    try {
                        // Native binding (binary protocol / server-side
                        // prepare): values never reach SQL text, so quoting
                        // is correct under any sql_mode, including
                        // NO_BACKSLASH_ESCAPES.
                        const values = Array.isArray(payload.params) ? payload.params : [];
                        const [rows] = await connection.execute(payload.query, values);
                        if (rows.insertId !== undefined || rows.affectedRows !== undefined) {
                            sendJson(res, 200, {
                                insertId: rows.insertId || 0,
                                affectedRows: rows.affectedRows || 0,
                            });
                        } else {
                            sendJson(res, 200, rows);
                        }
                    } finally {
                        connection.release();
                    }
                } catch (error) {
                    console.error('[oblsk_connector] query failed:', error.message);
                    sendJson(res, 500, { error: 'Database query failed' });
                }
            });
            return;
        }

        if (req.method === 'POST' && ['/transaction/begin', '/transaction/query', '/transaction/finish'].includes(req.url)) {
            readJsonBody(req, res, async (payload) => {
                if (!databaseConfig) {
                    sendJson(res, 503, { outcome: 'not_started' });
                    return;
                }

                try {
                    if (req.url === '/transaction/begin') {
                        const result = await transactionSessions.begin(databaseConfig.driver, databaseConfig);
                        sendJson(res, result.id ? 200 : 503, result);
                        return;
                    }

                    if (req.url === '/transaction/query') {
                        if (typeof payload.sessionId !== 'string' || payload.sessionId.length === 0
                            || typeof payload.query !== 'string' || payload.query.length === 0) {
                            sendJson(res, 400, { error: 'Invalid transaction query' });
                            return;
                        }
                        const result = await transactionSessions.execute(
                            payload.sessionId,
                            payload.query,
                            Array.isArray(payload.params) ? payload.params : [],
                        );
                        sendJson(res, 200, result);
                        return;
                    }

                    const result = await transactionSessions.finish(payload.sessionId, payload.commit === true);
                    sendJson(res, result.outcome === 'unknown' ? 500 : 200, result);
                } catch (error) {
                    console.error('[oblsk_connector] transaction session operation failed:', error.message);
                    sendJson(res, 500, { error: 'Database transaction session failed' });
                }
            });
            return;
        }

        if (req.method === 'POST' && req.url === '/transaction') {
            readJsonBody(req, res, async (payload) => {
                if (!databaseConfig) {
                    sendJson(res, 503, { success: false, outcome: 'not_started', error: 'Connector is not configured' });
                    return;
                }
                if (!Array.isArray(payload.queries) || payload.queries.length === 0) {
                    sendJson(res, 400, { success: false, outcome: 'not_started', error: 'No queries provided' });
                    return;
                }

                try {
                    const pool = await getPool();
                    if (databaseConfig.driver === 'postgres') {
                        const client = await pool.connect();
                        let transactionStarted = false;
                        let commitStarted = false;
                        let discardConnection = false;
                        try {
                            await client.query('BEGIN');
                            transactionStarted = true;
                            for (const item of payload.queries) {
                                const query = typeof item === 'string' ? item : item.query;
                                const values = typeof item === 'string' || !Array.isArray(item.values) ? [] : item.values;
                                const statementResult = await client.query(toPositionalParams(query), values);
                                assertExpectedAffectedRows(item, statementResult);
                            }
                            commitStarted = true;
                            await client.query('COMMIT');
                            sendJson(res, 200, { success: true, outcome: 'committed' });
                        } catch (error) {
                            let outcome = transactionStarted ? 'unknown' : 'not_started';
                            if (transactionStarted && !commitStarted) {
                                try {
                                    await client.query('ROLLBACK');
                                    outcome = 'rolled_back';
                                } catch (rollbackError) {
                                    console.error('[oblsk_connector] rollback failed:', rollbackError.message);
                                }
                            }
                            discardConnection = outcome === 'unknown';
                            console.error('[oblsk_connector] transaction failed:', error.message);
                            sendJson(res, outcome === 'rolled_back' ? 409 : 500, {
                                success: false,
                                outcome,
                                error: 'Database transaction failed',
                            });
                        } finally {
                            client.release(discardConnection ? new Error('unknown transaction outcome') : undefined);
                        }
                        return;
                    }

                    const connection = await pool.getConnection();
                    let transactionStarted = false;
                    let commitStarted = false;
                    let discardConnection = false;
                    try {
                        await connection.beginTransaction();
                        transactionStarted = true;
                        for (const item of payload.queries) {
                            const query = typeof item === 'string' ? item : item.query;
                            const values = typeof item === 'string' || !Array.isArray(item.values) ? [] : item.values;
                            const [statementResult] = await connection.execute(query, values);
                            assertExpectedAffectedRows(item, statementResult);
                        }
                        commitStarted = true;
                        await connection.commit();
                        sendJson(res, 200, { success: true, outcome: 'committed' });
                    } catch (error) {
                        let outcome = transactionStarted ? 'unknown' : 'not_started';
                        if (transactionStarted && !commitStarted) {
                            try {
                                await connection.rollback();
                                outcome = 'rolled_back';
                            } catch (rollbackError) {
                                console.error('[oblsk_connector] rollback failed:', rollbackError.message);
                            }
                        }
                        discardConnection = outcome === 'unknown';
                        console.error('[oblsk_connector] transaction failed:', error.message);
                        sendJson(res, outcome === 'rolled_back' ? 409 : 500, {
                            success: false,
                            outcome,
                            error: 'Database transaction failed',
                        });
                    } finally {
                        if (discardConnection && typeof connection.destroy === 'function') {
                            connection.destroy();
                        } else {
                            connection.release();
                        }
                    }
                } catch (error) {
                    console.error('[oblsk_connector] transaction could not start:', error.message);
                    sendJson(res, 503, {
                        success: false,
                        outcome: 'not_started',
                        error: 'Database transaction could not start',
                    });
                }
            });
            return;
        }

        req.resume();
        sendJson(res, 404, { error: 'Not found' });
    });

    server.closeDatabasePool = async () => {
        await transactionSessions.closeAll();
        if (poolPromise) {
            const pool = await poolPromise;
            await pool.end();
            poolPromise = null;
        }
    };

    return server;
}

function startFromEnvironment() {
    const port = Number(process.env.MYSQL_SERVER_PORT) || DEFAULT_PORT;
    const host = process.env.OBELISK_CONNECTOR_HOST || DEFAULT_HOST;
    const server = createConnectorServer();

    server.listen(port, host, () => {
        console.log(`[oblsk_connector] listening on ${host}:${port}`);
    });

    process.on('SIGTERM', async () => {
        await server.closeDatabasePool();
        server.close(() => process.exit(0));
    });

    return server;
}

if (require.main === module) {
    try {
        startFromEnvironment();
    } catch (error) {
        console.error(`[oblsk_connector] startup failed: ${error.message}`);
        process.exitCode = 1;
    }
}

module.exports = { createConnectorServer, startFromEnvironment, toPositionalParams };
