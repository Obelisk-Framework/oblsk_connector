const test = require('node:test');
const assert = require('node:assert/strict');
const { TransactionSessions } = require('../transaction-sessions');

function makeClient(driver, handlers = {}) {
    const calls = [];
    const client = {
        calls,
        async query(query, values) {
            calls.push(['query', query, values]);
            if (handlers.query) return handlers.query(query, values);
            if (query.startsWith('SELECT')) return { rows: [{ value: values?.[0] }], rowCount: 1 };
            if (query === 'COMMIT' && handlers.commitError) throw handlers.commitError;
            if (query === 'ROLLBACK' && handlers.rollbackError) throw handlers.rollbackError;
            return { rows: [], rowCount: 1 };
        },
        async execute(query, values) {
            calls.push(['execute', query, values]);
            if (handlers.execute) return handlers.execute(query, values);
            return [[{ value: values[0] }], []];
        },
        async beginTransaction() { calls.push(['beginTransaction']); },
        async commit() {
            calls.push(['commit']);
            if (handlers.commitError) throw handlers.commitError;
        },
        async rollback() {
            calls.push(['rollback']);
            if (handlers.rollbackError) throw handlers.rollbackError;
        },
        errorHandler: null,
        on(event, handler) { if (event === 'error') this.errorHandler = handler; },
        removeListener(event, handler) {
            if (event === 'error' && this.errorHandler === handler) this.errorHandler = null;
        },
        release(destroy) { calls.push(['release', destroy]); },
        destroy() { calls.push(['destroy']); },
    };
    return client;
}

function makeSessions(driver, client, options = {}) {
    const pool = driver === 'postgres'
        ? { connect: async () => client }
        : { getConnection: async () => client };
    return new TransactionSessions({
        getPool: async () => pool,
        toPositionalParams: (query) => {
            let index = 0;
            return query.replace(/\?/g, () => `$${++index}`);
        },
        ...options,
    });
}

for (const driver of ['mysql', 'postgres']) {
    test(`${driver} session pins queries to one SERIALIZABLE client and binds params`, async () => {
        const client = makeClient(driver);
        const sessions = makeSessions(driver, client);
        const begun = await sessions.begin(driver, {});
        assert.match(begun.id, /^[A-Za-z0-9_-]{40,}$/);

        const rows = await sessions.execute(begun.id, 'SELECT value FROM sample WHERE value = ?;', [7]);
        assert.deepEqual(rows, [{ value: 7 }]);
        assert.equal(client.calls[0][1], driver === 'postgres' ? 'BEGIN ISOLATION LEVEL SERIALIZABLE' : 'SET TRANSACTION ISOLATION LEVEL SERIALIZABLE');
        assert.deepEqual(client.calls.at(-1), driver === 'postgres'
            ? ['query', 'SELECT value FROM sample WHERE value = $1;', [7]]
            : ['execute', 'SELECT value FROM sample WHERE value = ?;', [7]]);

        assert.deepEqual(await sessions.finish(begun.id, true), { success: true, outcome: 'committed' });
        assert.ok(driver === 'postgres'
            ? client.calls.some((call) => call[0] === 'query' && call[1] === 'COMMIT')
            : client.calls.some((call) => call[0] === 'commit'));
    });
}

test('failed statement prevents commit and confirms rollback', async () => {
    const client = makeClient('postgres', { query: async (query) => {
        if (query.startsWith('SELECT')) throw Object.assign(new Error('bad query'), { code: '42601' });
        return { rows: [], rowCount: 0 };
    } });
    const sessions = makeSessions('postgres', client);
    const { id } = await sessions.begin('postgres', {});

    await assert.rejects(sessions.execute(id, 'SELECT invalid syntax', []), /bad query/);
    assert.deepEqual(await sessions.finish(id, true), { success: false, outcome: 'rolled_back' });
    assert.ok(client.calls.some((call) => call[1] === 'ROLLBACK'));
    assert.ok(!client.calls.some((call) => call[1] === 'COMMIT'));
});

test('explicit finish rollback uses the pinned connection and reports confirmation', async () => {
    const client = makeClient('mysql');
    const sessions = makeSessions('mysql', client);
    const { id } = await sessions.begin('mysql', {});

    assert.deepEqual(await sessions.finish(id, false), { success: false, outcome: 'rolled_back' });
    assert.ok(client.calls.some((call) => call[0] === 'rollback'));
    assert.ok(!client.calls.some((call) => call[0] === 'commit'));
});

test('PostgreSQL reports affected rows from a WITH UPDATE command', async () => {
    const client = makeClient('postgres', {
        query: async (query) => query.startsWith('WITH')
            ? { rows: [], rowCount: 1, command: 'UPDATE' }
            : { rows: [], rowCount: 0 },
    });
    const sessions = makeSessions('postgres', client);
    const { id } = await sessions.begin('postgres', {});

    assert.deepEqual(await sessions.execute(id, 'WITH target AS (SELECT 1) UPDATE accounts SET balance = 2', []), {
        insertId: 0,
        affectedRows: 1,
    });
    assert.deepEqual(await sessions.finish(id, true), { success: true, outcome: 'committed' });
});

test('session rejects transaction control, implicit-commit DDL, and multiple statements', async () => {
    const client = makeClient('mysql');
    const sessions = makeSessions('mysql', client);

    for (const query of ['COMMIT', '/* boundary */ ROLLBACK', 'CREATE TABLE sample (id INTEGER)', 'SELECT 1; UPDATE sample SET value = 2']) {
        const { id } = await sessions.begin('mysql', {});
        await assert.rejects(sessions.execute(id, query), /accept one SELECT, INSERT, UPDATE, DELETE, or WITH/);
        assert.deepEqual(await sessions.finish(id, true), { success: false, outcome: 'rolled_back' });
    }
    assert.ok(!client.calls.some((call) => call[0] === 'execute'));
});

test('serialization failure at commit reports rolled back', async () => {
    const client = makeClient('postgres', { commitError: Object.assign(new Error('serialization failure'), { code: '40001' }) });
    const sessions = makeSessions('postgres', client);
    const { id } = await sessions.begin('postgres', {});

    assert.deepEqual(await sessions.finish(id, true), { success: false, outcome: 'rolled_back' });
    assert.ok(client.calls.some((call) => call[1] === 'ROLLBACK'));
    assert.deepEqual(client.calls.at(-1), ['release', false]);
});

test('serialization failure remains a confirmed rollback even if cleanup fails', async () => {
    const client = makeClient('mysql', {
        commitError: Object.assign(new Error('deadlock'), { code: 'ER_LOCK_DEADLOCK', errno: 1213 }),
        rollbackError: new Error('connection lost after deadlock'),
    });
    const sessions = makeSessions('mysql', client);
    const { id } = await sessions.begin('mysql', {});

    assert.deepEqual(await sessions.finish(id, true), { success: false, outcome: 'rolled_back' });
    assert.ok(client.calls.some((call) => call[0] === 'destroy'));
});

test('checked-out PostgreSQL client errors fail the session and remove the listener on release', async () => {
    const client = makeClient('postgres');
    const sessions = makeSessions('postgres', client);
    const { id } = await sessions.begin('postgres', {});
    assert.equal(typeof client.errorHandler, 'function');

    client.errorHandler(new Error('idle client failed'));
    assert.deepEqual(await sessions.finish(id, true), { success: false, outcome: 'rolled_back' });
    assert.equal(client.errorHandler, null);
    assert.ok(client.calls.some((call) => call[1] === 'ROLLBACK'));
});

test('checked-out MySQL client errors fail the session and remove the listener on release', async () => {
    const client = makeClient('mysql');
    const sessions = makeSessions('mysql', client);
    const { id } = await sessions.begin('mysql', {});
    assert.equal(typeof client.errorHandler, 'function');

    client.errorHandler(new Error('idle connection failed'));
    assert.deepEqual(await sessions.finish(id, true), { success: false, outcome: 'rolled_back' });
    assert.equal(client.errorHandler, null);
    assert.ok(client.calls.some((call) => call[0] === 'rollback'));
});

test('uncertain commit failure destroys the client and reports unknown', async () => {
    const client = makeClient('mysql', { commitError: new Error('connection lost') });
    const sessions = makeSessions('mysql', client);
    const { id } = await sessions.begin('mysql', {});

    assert.deepEqual(await sessions.finish(id, true), { success: false, outcome: 'unknown' });
    assert.ok(client.calls.some((call) => call[0] === 'destroy'));
});

test('abandoned sessions are rolled back and released', async () => {
    const client = makeClient('mysql');
    const sessions = makeSessions('mysql', client, { ttlMs: 5 });
    const { id } = await sessions.begin('mysql', {});

    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(sessions.sessions.has(id), false);
    assert.ok(client.calls.some((call) => call[0] === 'rollback'));
    assert.ok(client.calls.some((call) => call[0] === 'release'));
});

test('pending session starts count against the session limit', async () => {
    const client = makeClient('mysql');
    let resolvePool;
    const poolPromise = new Promise((resolve) => { resolvePool = resolve; });
    const sessions = new TransactionSessions({
        getPool: () => poolPromise,
        toPositionalParams: (query) => query,
        maxSessions: 1,
    });

    const firstPromise = sessions.begin('mysql', {});
    assert.deepEqual(await sessions.begin('mysql', {}), { outcome: 'not_started' });
    resolvePool({ getConnection: async () => client });
    const first = await firstPromise;
    assert.equal(typeof first.id, 'string');
    assert.deepEqual(await sessions.finish(first.id, false), { success: false, outcome: 'rolled_back' });
});
