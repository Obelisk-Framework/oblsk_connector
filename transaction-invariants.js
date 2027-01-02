function assertExpectedAffectedRows(item, affectedRows) {
    if (!item || typeof item !== 'object' || item.expectedAffectedRows === undefined) return;
    const expected = item.expectedAffectedRows;
    if (!Number.isSafeInteger(expected) || expected < 0) {
        throw new Error('Invalid expectedAffectedRows transaction invariant');
    }
    if (affectedRows !== expected) {
        throw new Error(`Transaction invariant failed: expected ${expected} affected row(s), got ${affectedRows}`);
    }
}

async function rollbackOutcome(phase, rollback) {
    if (phase !== 'active' && phase !== 'committing') return 'unknown';

    try {
        await rollback();
        return phase === 'active' ? 'rolled_back' : 'unknown';
    } catch (rollbackError) {
        console.error('Rollback error:', rollbackError.message);
        return 'unknown';
    }
}

module.exports = { assertExpectedAffectedRows, rollbackOutcome };
