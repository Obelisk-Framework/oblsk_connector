const test = require('node:test');
const assert = require('node:assert/strict');
const { formatPostgresQueryResult } = require('../postgres-query-result');

test('formats an UPDATE result with no returned row as write metadata', () => {
    const result = { command: 'UPDATE', rowCount: 1, rows: [] };
    assert.deepEqual(formatPostgresQueryResult(result), { insertId: 0, affectedRows: 1 });
});

test('uses the returned id for INSERT commands', () => {
    const result = { command: 'INSERT', rowCount: 1, rows: [{ id: '42' }] };
    assert.deepEqual(formatPostgresQueryResult(result), { insertId: 42, affectedRows: 1 });
});

test('keeps SELECT rows as the response payload', () => {
    const rows = [{ id: 7, name: 'widget' }];
    assert.equal(formatPostgresQueryResult({ command: 'SELECT', rowCount: 1, rows }), rows);
});
