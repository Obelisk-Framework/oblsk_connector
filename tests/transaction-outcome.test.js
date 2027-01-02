const test = require('node:test');
const assert = require('node:assert/strict');
const { rollbackOutcome } = require('../transaction-invariants');

for (const { phase, expectedOutcome, expectsRollback } of [
    { phase: 'active', expectedOutcome: 'rolled_back', expectsRollback: true },
    { phase: 'committing', expectedOutcome: 'unknown', expectsRollback: true },
    { phase: 'beginning', expectedOutcome: 'unknown', expectsRollback: false },
]) {
    test(`${phase} failures preserve transaction outcome semantics`, async () => {
        let rollbackCalls = 0;
        const outcome = await rollbackOutcome(phase, async () => {
            rollbackCalls += 1;
        });

        assert.equal(outcome, expectedOutcome);
        assert.equal(rollbackCalls, Number(expectsRollback));
    });
}

test('a failed rollback leaves an active failure outcome-unknown', async () => {
    const originalError = console.error;
    console.error = () => {};
    let outcome;
    try {
        outcome = await rollbackOutcome('active', async () => {
            throw new Error('connection lost');
        });
    } finally {
        console.error = originalError;
    }
    assert.equal(outcome, 'unknown');
});
