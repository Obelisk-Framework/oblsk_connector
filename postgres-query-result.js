const WRITE_COMMANDS = new Set(['INSERT', 'UPDATE', 'DELETE']);

// PostgreSQL supplies the completed command independently of SQL comments and
// CTE prefixes, so use it to distinguish write metadata from returned rows.
function formatPostgresQueryResult(result) {
    if (!WRITE_COMMANDS.has(result.command)) return result.rows;

    const rawInsertId = result.rows.length > 0 ? Object.values(result.rows[0])[0] : 0;
    const numericInsertId = Number(rawInsertId);
    return {
        insertId: Number.isSafeInteger(numericInsertId) ? numericInsertId : rawInsertId,
        affectedRows: result.rowCount || 0,
    };
}

module.exports = { formatPostgresQueryResult };
