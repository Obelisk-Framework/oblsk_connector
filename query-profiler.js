const PROFILE_PREFIX = '[oblsk_connector:profile]';
const disabledCompletion = () => {};

function createQueryProfiler({ enabled = false, log = console.log, now = () => process.hrtime.bigint() } = {}) {
    return {
        start(operation) {
            if (!enabled) return disabledCompletion;

            const startedAt = now();
            return (driver, outcome, count = 0) => {
                const durationMs = Number(now() - startedAt) / 1_000_000;
                const record = {
                    operation,
                    driver,
                    duration_ms: Math.round(durationMs * 100) / 100,
                    outcome,
                    count,
                };
                log(`${PROFILE_PREFIX} ${JSON.stringify(record)}`);
            };
        },
    };
}

module.exports = { createQueryProfiler, PROFILE_PREFIX };
