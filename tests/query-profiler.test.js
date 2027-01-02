const test = require('node:test');
const assert = require('node:assert/strict');
const { createQueryProfiler, PROFILE_PREFIX } = require('../query-profiler');

test('profiling is disabled without reading the clock or writing logs', () => {
    let clockCalls = 0;
    const logs = [];
    const profiler = createQueryProfiler({
        log: (line) => logs.push(line),
        now: () => { clockCalls += 1; return 0n; },
    });

    const finish = profiler.start('query');
    finish('mysql', 'ok', 2);

    assert.equal(clockCalls, 0);
    assert.deepEqual(logs, []);
    assert.equal(finish, profiler.start('transaction'));
});

test('profiling writes duration and row/statement counts without SQL or params', () => {
    const ticks = [1_000_000n, 13_500_000n, 20_000_000n, 22_000_000n, 30_000_000n, 30_000_000n];
    const logs = [];
    const profiler = createQueryProfiler({
        enabled: true,
        log: (line) => logs.push(line),
        now: () => ticks.shift(),
    });

    profiler.start('query')('postgres', 'ok', 3);
    profiler.start('transaction')('mysql', 'error', 2);
    profiler.start('query')('unknown', 'error');

    const records = logs.map((line) => {
        assert.ok(line.startsWith(`${PROFILE_PREFIX} `));
        assert.doesNotMatch(line, /SELECT|secret-value|params/i);
        return JSON.parse(line.slice(PROFILE_PREFIX.length + 1));
    });
    assert.deepEqual(records, [
        { operation: 'query', driver: 'postgres', duration_ms: 12.5, outcome: 'ok', count: 3 },
        { operation: 'transaction', driver: 'mysql', duration_ms: 2, outcome: 'error', count: 2 },
        { operation: 'query', driver: 'unknown', duration_ms: 0, outcome: 'error', count: 0 },
    ]);
});
