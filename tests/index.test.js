'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');

const { createConnectorServer, toPositionalParams } = require('../index');

const TEST_TOKEN = 'test-token-123456';

function request(port, path, { token = TEST_TOKEN, body = {}, rawBody, chunked = false } = {}) {
    const payload = rawBody === undefined ? JSON.stringify(body) : rawBody;
    const headers = {
        authorization: `Bearer ${token}`,
        'content-type': 'application/json',
    };
    if (!chunked) headers['content-length'] = Buffer.byteLength(payload);

    return new Promise((resolve, reject) => {
        const req = http.request({
            host: '127.0.0.1',
            port,
            path,
            method: 'POST',
            headers,
        }, (res) => {
            let responseBody = '';
            res.setEncoding('utf8');
            res.on('data', (chunk) => { responseBody += chunk; });
            res.on('end', () => resolve({ status: res.statusCode, body: JSON.parse(responseBody) }));
        });
        req.on('error', reject);
        req.end(payload);
    });
}

async function withServer(options, callback) {
    const server = createConnectorServer(options);
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    const port = server.address().port;
    try {
        await callback(port);
    } finally {
        await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    }
}

function fakeMySql() {
    const calls = { configs: [], queries: [], executed: [], queryError: null, commitError: null, nextAffectedRows: null, nextInsertId: null, commits: 0, rollbacks: 0, destroys: 0 };
    return {
        calls,
        module: {
            createPool(config) {
                calls.configs.push(config);
                return {
                    async getConnection() {
                        return {
                            async query(sql) {
                                calls.queries.push(sql);
                                if (calls.queryError) throw calls.queryError;
                                return [[{ value: 1 }]];
                            },
                            async execute(sql, values) {
                                calls.executed.push({ sql, values: values || [] });
                                if (calls.queryError) throw calls.queryError;
                                if (calls.nextAffectedRows !== null) {
                                    const affectedRows = calls.nextAffectedRows;
                                    calls.nextAffectedRows = null;
                                    return [{ affectedRows }];
                                }
                                if (calls.nextInsertId !== null) {
                                    const insertId = calls.nextInsertId;
                                    calls.nextInsertId = null;
                                    return [{ insertId, affectedRows: 1 }];
                                }
                                return [[{ value: 1 }]];
                            },
                            async beginTransaction() {},
                            async commit() {
                                calls.commits += 1;
                                if (calls.commitError) throw calls.commitError;
                            },
                            async rollback() { calls.rollbacks += 1; },
                            destroy() { calls.destroys += 1; },
                            release() {},
                        };
                    },
                    async end() {},
                };
            },
        },
    };
}

test('rejects startup without an authentication token', () => {
    const mysql = fakeMySql();
    assert.throws(
        () => createConnectorServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: '' }),
        /authentication token/i,
    );
});

test('rejects unauthenticated queries before touching a database', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const response = await request(port, '/query', { token: 'wrong-token', body: { query: 'SELECT 1' } });
        assert.equal(response.status, 401);
        assert.equal(mysql.calls.queries.length, 0);
    });
});

test('rejects authenticated queries until the destination is configured', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const response = await request(port, '/query', { body: { query: 'SELECT 1' } });
        assert.equal(response.status, 503);
        assert.equal(mysql.calls.configs.length, 0);
        assert.equal(mysql.calls.queries.length, 0);
    });
});

test('configures one server-owned destination and ignores operation destination fields', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const configured = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(configured.status, 200);

        const response = await request(port, '/query', {
            body: { query: 'SELECT 1', host: 'attacker.invalid', user: 'root', password: '' },
        });
        assert.equal(response.status, 200);
        const transaction = await request(port, '/transaction', {
            body: { queries: ['UPDATE widgets SET value = 1'], host: 'attacker.invalid', password: 'wrong' },
        });
        assert.equal(transaction.status, 200);
        assert.equal(transaction.body.outcome, 'committed');
        assert.equal(mysql.calls.configs.length, 1);
        assert.equal(mysql.calls.configs[0].host, 'db.internal');
        assert.equal(mysql.calls.configs[0].user, 'obelisk');
        assert.equal(mysql.calls.configs[0].supportBigNumbers, true);
        assert.equal(mysql.calls.configs[0].bigNumberStrings, true);
    });
});

test('authenticated transaction sessions reuse the configured destination and bind query values', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });

        const begun = await request(port, '/transaction/begin', { body: { host: 'attacker.invalid', password: 'wrong' } });
        assert.equal(begun.status, 200);
        assert.equal(typeof begun.body.id, 'string');
        assert.ok(begun.body.id.length >= 40);

        const result = await request(port, '/transaction/query', {
            body: { sessionId: begun.body.id, query: 'SELECT value FROM widgets WHERE value = ?', params: [9] },
        });
        assert.equal(result.status, 200);
        assert.deepEqual(mysql.calls.executed.at(-1), {
            sql: 'SELECT value FROM widgets WHERE value = ?',
            values: [9],
        });

        const rejected = await request(port, '/transaction/query', {
            body: { sessionId: begun.body.id, query: 'COMMIT' },
        });
        assert.equal(rejected.status, 500);
        const finished = await request(port, '/transaction/finish', { body: { sessionId: begun.body.id, commit: true } });
        assert.deepEqual(finished.body, { success: false, outcome: 'rolled_back' });
        assert.equal(mysql.calls.commits, 0);
        assert.equal(mysql.calls.rollbacks, 1);
    });
});

test('preserves unsafe bigint insert ids as strings through the query endpoint', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const configured = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(configured.status, 200);
        mysql.calls.nextInsertId = '9007199254740993';
        const response = await request(port, '/query', { body: { query: 'INSERT INTO widgets (name) VALUES (\'a\')' } });
        assert.equal(response.status, 200);
        assert.equal(response.body.insertId, '9007199254740993');
        assert.equal(response.body.affectedRows, 1);
    });
});

test('rolls back when a guarded statement affects an unexpected row count', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const configured = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(configured.status, 200);

        mysql.calls.nextAffectedRows = 0;
        const response = await request(port, '/transaction', {
            body: { queries: [{ query: 'UPDATE balances SET amount = amount - 10 WHERE amount >= 10', expectedAffectedRows: 1 }] },
        });
        assert.equal(response.status, 409);
        assert.equal(response.body.outcome, 'rolled_back');
        assert.equal(mysql.calls.rollbacks, 1);
        assert.equal(mysql.calls.commits, 0);
    });
});

test('reports rolled_back when a statement fails and rollback succeeds', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const configured = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(configured.status, 200);

        mysql.calls.queryError = new Error('statement failed');
        const response = await request(port, '/transaction', { body: { queries: ['UPDATE widgets SET value = 1'] } });
        assert.equal(response.status, 409);
        assert.equal(response.body.success, false);
        assert.equal(response.body.outcome, 'rolled_back');
        assert.equal(mysql.calls.rollbacks, 1);
        assert.equal(mysql.calls.commits, 0);
        assert.equal(mysql.calls.destroys, 0);
    });
});

test('reports unknown rather than rolled_back when commit throws', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const configured = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(configured.status, 200);

        mysql.calls.commitError = new Error('connection lost during commit');
        const response = await request(port, '/transaction', { body: { queries: ['UPDATE widgets SET value = 1'] } });
        assert.equal(response.status, 500);
        assert.equal(response.body.success, false);
        assert.equal(response.body.outcome, 'unknown');
        assert.equal(mysql.calls.commits, 1);
        assert.equal(mysql.calls.destroys, 1);
    });
});

test('returns an HTTP failure instead of an empty successful result when SQL fails', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const configured = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(configured.status, 200);

        mysql.calls.queryError = new Error('private database detail');
        const response = await request(port, '/query', { body: { query: 'SELECT broken' } });
        assert.equal(response.status, 500);
        assert.equal(response.body.error, 'Database query failed');
        assert.doesNotMatch(JSON.stringify(response.body), /private database detail/);
    });
});

test('does not report configured until database connectivity succeeds', async () => {
    const mysqlModule = {
        createPool() {
            return {
                async getConnection() { throw new Error('database unavailable'); },
                async end() {},
            };
        },
    };
    await withServer({ mysqlModule, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const response = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(response.status, 503);

        const health = await new Promise((resolve, reject) => {
            http.get({ host: '127.0.0.1', port, path: '/health' }, (res) => {
                let body = '';
                res.on('data', (chunk) => { body += chunk; });
                res.on('end', () => resolve(JSON.parse(body)));
            }).on('error', reject);
        });
        assert.equal(health.configured, false);
    });
});

test('refuses destination reconfiguration without restarting the sidecar', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const first = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        const second = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'other.internal', port: 3306, user: 'root', password: 'other', database: 'other' },
        });
        assert.equal(first.status, 200);
        assert.equal(second.status, 409);
    });
});

test('rejects request bodies over the configured limit', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN, maxBodyBytes: 64 }, async (port) => {
        const rawBody = JSON.stringify({ query: `SELECT '${'x'.repeat(100)}'` });
        const declared = await request(port, '/query', { rawBody });
        const streamed = await request(port, '/query', { rawBody, chunked: true });
        assert.equal(declared.status, 413);
        assert.equal(streamed.status, 413);
        assert.equal(mysql.calls.queries.length, 0);
    });
});

test('toPositionalParams leaves quoted question marks, comments, dollar quotes, and JSONB operators untouched', () => {
    assert.equal(toPositionalParams(`SELECT '?', ?`), `SELECT '?', $1`);
    assert.equal(toPositionalParams(`SELECT 'a''?b', ?`), `SELECT 'a''?b', $1`);
    assert.equal(toPositionalParams(`SELECT E'can\\'t ?', ?`), `SELECT E'can\\'t ?', $1`);
    assert.equal(toPositionalParams('SELECT "col?", `t?` FROM t WHERE x = ?'), 'SELECT "col?", `t?` FROM t WHERE x = $1');
    assert.equal(toPositionalParams('SELECT 1 -- comment ?\n, ?'), 'SELECT 1 -- comment ?\n, $1');
    assert.equal(toPositionalParams('SELECT /* ? */ ?'), 'SELECT /* ? */ $1');
    assert.equal(toPositionalParams("SELECT $$ ? $$, $$tag$ ? $tag$$, ?"), 'SELECT $$ ? $$, $$tag$ ? $tag$$, $1');
    assert.equal(toPositionalParams(`data ?| array['a']`), `data ?| array['a']`);
    assert.equal(toPositionalParams(`data ?& array['a']`), `data ?& array['a']`);
    assert.equal(toPositionalParams('UPDATE t SET a = ?, b = ? WHERE id = ?'), 'UPDATE t SET a = $1, b = $2 WHERE id = $3');
    assert.equal(toPositionalParams(`WHERE name = ?`, ['x']), 'WHERE name = $1');
});

test('mysql queries bind values natively instead of interpolating them', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const configured = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(configured.status, 200);

        const hostile = "value with ' quote and \\\\ backslash and ? placeholder -- comment";
        const response = await request(port, '/query', {
            body: { query: 'SELECT id FROM users WHERE name = ? AND note = ?', params: [hostile, 7] },
        });
        assert.equal(response.status, 200);
        assert.equal(mysql.calls.executed.length, 1);
        assert.equal(mysql.calls.executed[0].sql, 'SELECT id FROM users WHERE name = ? AND note = ?');
        assert.deepEqual(mysql.calls.executed[0].values, [hostile, 7]);
        // The configure-time health check is the only non-bound query issued.
        assert.deepEqual(mysql.calls.queries, ['SELECT 1']);
    });
});

test('mysql transactions bind statement values natively', async () => {
    const mysql = fakeMySql();
    await withServer({ mysqlModule: mysql.module, PgPoolClass: class {}, authToken: TEST_TOKEN }, async (port) => {
        const configured = await request(port, '/configure', {
            body: { driver: 'mysql', host: 'db.internal', port: 3306, user: 'obelisk', password: 'secret', database: 'fivem' },
        });
        assert.equal(configured.status, 200);

        mysql.calls.nextAffectedRows = 1;
        const response = await request(port, '/transaction', {
            body: { queries: [{ query: 'UPDATE users SET note = ? WHERE id = ?', values: ["it's \\ ? -- done", 5], expectedAffectedRows: 1 }] },
        });
        assert.equal(response.status, 200);
        assert.equal(response.body.outcome, 'committed');
        assert.equal(mysql.calls.executed[0].sql, 'UPDATE users SET note = ? WHERE id = ?');
        assert.deepEqual(mysql.calls.executed[0].values, ["it's \\ ? -- done", 5]);
    });
});
