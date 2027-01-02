const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const net = require('node:net');
const path = require('node:path');
const { randomBytes } = require('node:crypto');
const { PROFILE_PREFIX } = require('../query-profiler');

const drivers = ['mysql', 'postgres'].map((driver) => {
    const prefix = `OBELISK_TEST_${driver.toUpperCase()}_`;
    return {
        driver,
        host: process.env[`${prefix}HOST`] || '127.0.0.1',
        port: Number(process.env[`${prefix}PORT`] || (driver === 'postgres' ? 5432 : 3306)),
        user: process.env[`${prefix}USER`],
        password: process.env[`${prefix}PASSWORD`] || '',
        database: process.env[`${prefix}DATABASE`],
    };
});

const enabled = process.env.OBELISK_RUN_DB_INTEGRATION === '1';

function freePort() {
    return new Promise((resolve, reject) => {
        const socket = net.createServer();
        socket.once('error', reject);
        socket.listen(0, '127.0.0.1', () => {
            const { port } = socket.address();
            socket.close((error) => error ? reject(error) : resolve(port));
        });
    });
}

async function waitForSidecar(url, child) {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
        if (child.exitCode !== null) throw new Error(`Sidecar exited with code ${child.exitCode}`);
        try {
            const response = await fetch(`${url}/health`);
            if (response.ok) return;
        } catch (_) {
            await new Promise((resolve) => setTimeout(resolve, 100));
        }
    }
    throw new Error('Sidecar did not become ready');
}

async function post(url, pathName, payload) {
    const response = await fetch(`${url}${pathName}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
    });
    return { status: response.status, body: await response.json() };
}

async function waitForProfileRecord(records, startIndex, predicate) {
    const deadline = Date.now() + 2_000;
    while (Date.now() < deadline) {
        const record = records.slice(startIndex).find(predicate);
        if (record) return record;
        await new Promise((resolve) => setTimeout(resolve, 20));
    }
    throw new Error('Sidecar did not write the expected query profile record');
}

test('transaction endpoint commits and rolls back on live MariaDB and PostgreSQL', {
    skip: enabled ? false : 'set OBELISK_RUN_DB_INTEGRATION=1 to run against disposable databases',
}, async (t) => {
    for (const db of drivers) {
        assert.ok(db.user && db.database, `credentials and database are required for ${db.driver}`);
    }

    const port = await freePort();
    const url = `http://127.0.0.1:${port}`;
    const child = spawn(process.execPath, [path.join(__dirname, '..', 'index.js')], {
        env: { ...process.env, MYSQL_SERVER_PORT: String(port), OBELISK_CONNECTOR_PROFILE: '1' },
        stdio: ['ignore', 'pipe', 'ignore'],
    });
    const profileRecords = [];
    let stdoutBuffer = '';
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk) => {
        stdoutBuffer += chunk;
        const lines = stdoutBuffer.split('\n');
        stdoutBuffer = lines.pop();
        for (const line of lines) {
            if (line.startsWith(`${PROFILE_PREFIX} `)) {
                profileRecords.push(JSON.parse(line.slice(PROFILE_PREFIX.length + 1)));
            }
        }
    });

    try {
        await waitForSidecar(url, child);
        const invalid = await post(url, '/transaction', { queries: [] });
        assert.equal(invalid.status, 400);
        assert.deepEqual(invalid.body, { success: false, outcome: 'not_started', error: 'No queries provided' });

        for (const db of drivers) {
            await t.test(db.driver, async () => {
                const table = `oblsk_tx_${db.driver}_${randomBytes(5).toString('hex')}`;
                const send = (query) => post(url, '/query', { ...db, query });
                const selectIds = async () => {
                    const response = await send(`SELECT id FROM ${table} ORDER BY id`);
                    assert.equal(response.status, 200);
                    return response.body.map((row) => Number(row.id));
                };

                await send(`CREATE TABLE ${table} (id INTEGER PRIMARY KEY, value INTEGER NOT NULL)`);
                try {
                    const committed = await post(url, '/transaction', {
                        ...db,
                        queries: [
                            { query: `INSERT INTO ${table} (id, value) VALUES (1, 10)` },
                            { query: `INSERT INTO ${table} (id, value) VALUES (2, 20)` },
                        ],
                    });
                    assert.equal(committed.status, 200);
                    assert.deepEqual(committed.body, { success: true, outcome: 'committed' });
                    assert.deepEqual(await selectIds(), [1, 2]);

                    const sqlFailure = await post(url, '/transaction', {
                        ...db,
                        queries: [
                            { query: `INSERT INTO ${table} (id, value) VALUES (3, 30)` },
                            { query: `INSERT INTO ${table} (id, value) VALUES (1, 10)` },
                        ],
                    });
                    assert.equal(sqlFailure.status, 500);
                    assert.equal(sqlFailure.body.outcome, 'rolled_back');
                    assert.deepEqual(await selectIds(), [1, 2]);

                    const invariantFailure = await post(url, '/transaction', {
                        ...db,
                        queries: [{
                            query: `INSERT INTO ${table} (id, value) VALUES (4, 40)`,
                            expectedAffectedRows: 0,
                        }],
                    });
                    assert.equal(invariantFailure.status, 500);
                    assert.equal(invariantFailure.body.outcome, 'rolled_back');
                    assert.deepEqual(await selectIds(), [1, 2]);

                    if (db.driver === 'postgres') {
                        const profileStart = profileRecords.length;
                        const cteInsert = await send(`/* CTE affected-row profile regression */ WITH source AS (SELECT generate_series(3, 5) AS id) INSERT INTO ${table} (id, value) SELECT id, id * 10 FROM source`);
                        assert.equal(cteInsert.status, 200);
                        const profile = await waitForProfileRecord(profileRecords, profileStart, (record) =>
                            record.operation === 'query' && record.driver === 'postgres' && record.count === 3);
                        assert.equal(profile.outcome, 'ok');
                        assert.equal(profile.count, 3);
                        assert.deepEqual(await selectIds(), [1, 2, 3, 4, 5]);
                    }
                } finally {
                    await send(`DROP TABLE ${table}`);
                }
            });
        }
    } finally {
        if (child.exitCode === null && child.signalCode === null) {
            await new Promise((resolve) => {
                const timeout = setTimeout(() => child.kill('SIGKILL'), 2_000);
                child.once('exit', () => {
                    clearTimeout(timeout);
                    resolve();
                });
                child.kill('SIGTERM');
            });
        }
    }
});
