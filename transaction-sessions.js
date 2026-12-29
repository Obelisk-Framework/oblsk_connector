const { randomBytes } = require('node:crypto');

const SESSION_TTL_MS = 60_000;
const MAX_SESSIONS = 100;

const isSerializationFailure = (error) => (
    error?.code === '40001'
    || error?.code === '40P01'
    || error?.code === 'ER_LOCK_DEADLOCK'
    || error?.errno === 1213
);

const assertSupportedStatement = (query) => {
    const trimmed = query.trim();
    const statement = trimmed.replace(/^(?:\s|--[^\n]*(?:\n|$)|\/\*[\s\S]*?\*\/)+/, '');
    const withoutTrailingSemicolon = statement.endsWith(';') ? statement.slice(0, -1) : statement;
    if (withoutTrailingSemicolon.includes(';') || !/^(SELECT|INSERT|UPDATE|DELETE|WITH)\b/i.test(withoutTrailingSemicolon)) {
        throw new Error('Transaction sessions accept one SELECT, INSERT, UPDATE, DELETE, or WITH statement');
    }
};

class TransactionSessions {
    constructor({ getPool, toPositionalParams, ttlMs = SESSION_TTL_MS, maxSessions = MAX_SESSIONS }) {
        this.getPool = getPool;
        this.toPositionalParams = toPositionalParams;
        this.ttlMs = ttlMs;
        this.maxSessions = maxSessions;
        this.sessions = new Map();
        this.pendingBegins = 0;
    }

    async begin(driver, config) {
        if (this.sessions.size + this.pendingBegins >= this.maxSessions) return { outcome: 'not_started' };

        this.pendingBegins += 1;
        let client;
        let session;
        let clientError = false;
        let errorHandler;
        try {
            const pool = await this.getPool(driver, config);
            client = driver === 'postgres' ? await pool.connect() : await pool.getConnection();
            if (typeof client.on === 'function') {
                errorHandler = () => {
                    clientError = true;
                    if (session) session.failed = true;
                };
                client.on('error', errorHandler);
            }
            if (driver === 'postgres') {
                await client.query('BEGIN ISOLATION LEVEL SERIALIZABLE');
            } else {
                await client.query('SET TRANSACTION ISOLATION LEVEL SERIALIZABLE');
                await client.beginTransaction();
            }
        } catch (_) {
            this.release(driver, client, true, errorHandler);
            this.pendingBegins -= 1;
            return { outcome: 'not_started' };
        }
        this.pendingBegins -= 1;

        let id;
        do {
            id = randomBytes(32).toString('base64url');
        } while (this.sessions.has(id));

        session = { id, driver, client, errorHandler, queue: Promise.resolve(), state: 'active', failed: clientError };
        this.sessions.set(id, session);
        session.timer = setTimeout(() => {
            this.finish(id, false).catch(() => {});
        }, this.ttlMs);
        session.timer.unref?.();
        return { id };
    }

    execute(id, query, params = []) {
        const session = this.sessions.get(id);
        if (!session || session.state !== 'active') {
            return Promise.reject(new Error('Transaction session is unavailable'));
        }
        const operation = session.queue.then(async () => {
            if (session.failed) throw new Error('Transaction session has failed');
            try {
                assertSupportedStatement(query);
                if (session.driver === 'postgres') {
                    const result = await session.client.query(this.toPositionalParams(query), params);
                    if (/^\s*(INSERT|UPDATE|DELETE)/i.test(query)
                        || ['INSERT', 'UPDATE', 'DELETE'].includes(result.command)) {
                        const rawInsertId = result.rows.length > 0 ? Object.values(result.rows[0])[0] : 0;
                        const numericInsertId = Number(rawInsertId);
                        const insertId = Number.isSafeInteger(numericInsertId) ? numericInsertId : rawInsertId;
                        return { insertId: insertId || 0, affectedRows: result.rowCount || 0 };
                    }
                    return result.rows;
                }

                const [rows] = await session.client.execute(query, params);
                if (rows.insertId !== undefined || rows.affectedRows !== undefined) {
                    return { insertId: rows.insertId || 0, affectedRows: rows.affectedRows || 0 };
                }
                return rows;
            } catch (error) {
                session.failed = true;
                throw error;
            }
        });
        session.queue = operation.then(() => undefined, () => undefined);
        return operation;
    }

    finish(id, commit) {
        const session = this.sessions.get(id);
        if (!session) return Promise.resolve({ success: false, outcome: 'unknown' });
        if (session.finishPromise) return session.finishPromise;

        session.state = 'closing';
        clearTimeout(session.timer);
        session.finishPromise = session.queue.then(() => this.complete(session, commit === true));
        return session.finishPromise;
    }

    async complete(session, commit) {
        let outcome = 'unknown';
        let destroy = false;
        const { driver, client, id, errorHandler } = session;

        if (!commit || session.failed) {
            try {
                if (driver === 'postgres') await client.query('ROLLBACK');
                else await client.rollback();
                outcome = 'rolled_back';
            } catch (_) {
                destroy = true;
            }
        } else {
            try {
                if (driver === 'postgres') await client.query('COMMIT');
                else await client.commit();
                outcome = 'committed';
            } catch (error) {
                if (isSerializationFailure(error)) {
                    outcome = 'rolled_back';
                    try {
                        if (driver === 'postgres') await client.query('ROLLBACK');
                        else await client.rollback();
                    } catch (_) {
                        destroy = true;
                    }
                } else {
                    destroy = true;
                }
            }
        }

        this.sessions.delete(id);
        session.state = 'closed';
        this.release(driver, client, destroy || outcome === 'unknown', errorHandler);
        return { success: outcome === 'committed', outcome };
    }

    release(driver, client, destroy, errorHandler) {
        if (!client) return;
        try {
            if (errorHandler && typeof client.removeListener === 'function') {
                client.removeListener('error', errorHandler);
            }
            if (driver === 'postgres') {
                client.release(destroy);
            }
            else if (destroy) client.destroy();
            else client.release();
        } catch (_) {
            // A broken client is discarded by the driver when release fails.
        }
    }

    async closeAll() {
        await Promise.all([...this.sessions.keys()].map((id) => this.finish(id, false)));
    }
}

module.exports = { TransactionSessions, isSerializationFailure };
