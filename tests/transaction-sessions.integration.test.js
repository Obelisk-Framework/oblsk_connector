const test = require("node:test");
const assert = require("node:assert/strict");
const { randomBytes } = require("node:crypto");
const mysql = require("mysql2/promise");
const { Pool: PgPool } = require("pg");
const { TransactionSessions, isSerializationFailure } = require("../transaction-sessions");

const timeoutMs = 5_000;
const enabled = process.env.OBELISK_RUN_DB_INTEGRATION === "1";
const drivers = ["mysql", "postgres"].map((driver) => {
    const prefix = "OBELISK_TEST_" + driver.toUpperCase() + "_";
    return {
        driver,
        host: process.env[prefix + "HOST"] || "127.0.0.1",
        port: Number(process.env[prefix + "PORT"] || (driver === "postgres" ? 5432 : 3306)),
        user: process.env[prefix + "USER"],
        password: process.env[prefix + "PASSWORD"] || "",
        database: process.env[prefix + "DATABASE"],
    };
});

function within(work, label) {
    let timer;
    const timeout = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(label + " timed out")), timeoutMs);
    });
    return Promise.race([work, timeout]).finally(() => clearTimeout(timer));
}

function toPositionalParams(query) {
    let index = 0;
    return query.replace(/\?/g, () => "$" + String(++index));
}

function createPool(db) {
    const config = { host: db.host, port: db.port, user: db.user, password: db.password, database: db.database };
    return db.driver === "mysql"
        ? mysql.createPool({ ...config, connectionLimit: 4, connectTimeout: timeoutMs })
        : new PgPool({ ...config, max: 4, connectionTimeoutMillis: timeoutMs });
}

async function runRace(db) {
    const pool = createPool(db);
    const sessions = new TransactionSessions({ getPool: async () => pool, toPositionalParams, ttlMs: 30_000 });
    const table = "oblsk_purchase_" + db.driver + "_" + randomBytes(6).toString("hex");
    const engine = db.driver === "mysql" ? " ENGINE=InnoDB" : "";
    try {
        await within(pool.query("CREATE TABLE " + table + " (id INTEGER PRIMARY KEY, balance INTEGER NOT NULL)" + engine), "create " + db.driver + " table");
        await within(pool.query("INSERT INTO " + table + " (id, balance) VALUES (1, 100)"), "seed " + db.driver + " table");

        const readYourWrites = await within(sessions.begin(db.driver, db), db.driver + " begin read-your-writes transaction");
        await within(sessions.execute(readYourWrites.id, "UPDATE " + table + " SET balance = ? WHERE id = ?", [90, 1]), db.driver + " update in transaction");
        const ownRead = await within(sessions.execute(readYourWrites.id, "SELECT balance FROM " + table + " WHERE id = ?", [1]), db.driver + " read own write");
        assert.equal(Number(ownRead[0].balance), 90);
        assert.deepEqual(await within(sessions.finish(readYourWrites.id, false), db.driver + " roll back read-your-writes transaction"), {
            success: false,
            outcome: "rolled_back",
        });
        const afterRollback = await within(pool.query("SELECT balance FROM " + table + " WHERE id = 1"), db.driver + " read rollback balance");
        const rollbackRows = db.driver === "postgres" ? afterRollback.rows : afterRollback[0];
        assert.equal(Number(rollbackRows[0].balance), 100);

        const transactions = await within(Promise.all([
            sessions.begin(db.driver, db),
            sessions.begin(db.driver, db),
        ]), "begin " + db.driver + " transactions");
        const ids = transactions.map((transaction) => transaction.id);
        assert.ok(ids[0] && ids[1], db.driver + " transactions should start");
        assert.notEqual(ids[0], ids[1]);

        const backend = db.driver === "postgres" ? "pg_backend_pid()" : "CONNECTION_ID()";
        const reads = await within(Promise.all(ids.map((id) => sessions.execute(
            id,
            "SELECT " + backend + " AS connection_id, balance FROM " + table + " WHERE id = 1",
        ))), db.driver + " concurrent reads");
        assert.ok(reads.every((rows) => rows.length === 1));
        assert.notEqual(Number(reads[0][0].connection_id), Number(reads[1][0].connection_id));
        assert.deepEqual(reads.map((rows) => Number(rows[0].balance)), [100, 100]);

        const costs = [70, 80];
        const updates = await within(Promise.all(reads.map(async (rows, index) => {
            try {
                const result = await sessions.execute(
                    ids[index],
                    "UPDATE " + table + " SET balance = ? WHERE id = ?",
                    [Number(rows[0].balance) - costs[index], 1],
                );
                assert.equal(Number(result.affectedRows), 1);
                return await sessions.finish(ids[index], true);
            } catch (error) {
                assert.ok(isSerializationFailure(error), db.driver + " competing debit should fail only for serialization/deadlock");
                return sessions.finish(ids[index], false);
            }
        })), db.driver + " competing debits");

        assert.deepEqual(updates.map((result) => result.outcome).sort(), ["committed", "rolled_back"]);
        const winner = updates.findIndex((result) => result.outcome === "committed");
        const final = await within(pool.query("SELECT balance FROM " + table + " WHERE id = 1"), "read " + db.driver + " balance");
        const rows = db.driver === "postgres" ? final.rows : final[0];
        assert.equal(Number(rows[0].balance), 100 - costs[winner]);
    } finally {
        try {
            await within(sessions.closeAll(), "close " + db.driver + " transactions");
        } finally {
            try {
                await within(pool.query("DROP TABLE IF EXISTS " + table), "drop " + db.driver + " table");
            } finally {
                await within(pool.end(), "close " + db.driver + " pool");
            }
        }
    }
}

test("TransactionSessions isolates competing purchases on live MariaDB/MySQL and PostgreSQL", {
    skip: enabled ? false : "set OBELISK_RUN_DB_INTEGRATION=1 to run against disposable databases",
    timeout: timeoutMs * 8,
}, async (t) => {
    for (const db of drivers) {
        assert.ok(db.user && db.database, "credentials and database are required for " + db.driver);
        await t.test(db.driver, { timeout: timeoutMs * 5 }, () => runRace(db));
    }
});
