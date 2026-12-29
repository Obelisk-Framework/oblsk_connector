# oblsk_connector

Authenticated local MySQL/PostgreSQL sidecar for the Obelisk Framework. Obelisk's Lua resource talks to this Node.js process over loopback HTTP because FXServer's Lua sandbox has no native database driver.

## Security model

- The sidecar binds to `127.0.0.1` by default. Do not change `OBELISK_CONNECTOR_HOST` to a public interface.
- `/query`, `/transaction`, `/transaction/begin`, `/transaction/query`, `/transaction/finish`, and `/configure` require a bearer token of at least 16 characters.
- Database connection settings are accepted once through authenticated `/configure`; individual query requests cannot select another database or supply credentials. Configuration succeeds only after a database connection probe.
- Request bodies default to a 1 MiB maximum (`OBELISK_CONNECTOR_MAX_BODY_BYTES`).
- Query transport, HTTP, timeout, and response-decoding failures propagate to the ORM instead of being returned as successful empty results.
- Transactions return `committed`, `rolled_back`, or `not_started` as a second value. A timeout or commit-phase connection failure throws an explicit **outcome unknown** error because the database may still commit; never retry it automatically.
- A statement may include `expectedAffectedRows`; the sidecar rolls the entire transaction back before commit if the database reports a different affected-row count. Use this for guarded economy writes.

## Interactive transactions

Use `beginTransactionSync()` to open a session, pass its id as the third argument to `executeSync(query, params, sessionId)`, then call `finishTransactionSync(sessionId, true)` to commit or `finishTransactionSync(sessionId, false)` to roll back. Session queries use bound parameters on one pinned `SERIALIZABLE` connection and can read writes made earlier in that session. Unfinished sessions are rolled back after 60 seconds.

Each session query accepts one `SELECT`, `INSERT`, `UPDATE`, `DELETE`, or `WITH` statement, optionally followed by one trailing semicolon. Transaction-control, DDL, and internal semicolons are rejected so a query cannot end or implicitly commit the transaction managed by the session.

The Docker entrypoint generates an ephemeral 32-byte token and supplies it to both processes automatically.

For a manual/non-Docker deployment, generate one secret and provide the same value to both processes:

```bash
export OBELISK_CONNECTOR_TOKEN="$(openssl rand -hex 32)"
npm start
```

Then start FXServer with the matching non-replicated convar (do not use `setr` and do not commit the value):

```text
+set oblsk_connector_token "<same generated value>" +exec server.cfg
```

Optional transport settings:

- Node: `MYSQL_SERVER_PORT` (default `3000`), `OBELISK_CONNECTOR_HOST` (default and recommended `127.0.0.1`).
- FXServer: `oblsk_connector_port` must match `MYSQL_SERVER_PORT`.

## Tests

```bash
npm test
npm run test:readiness
```

`test:readiness` requires Lua 5.4 and exercises startup retry and readiness gating.

## Credits

- [oxmysql](https://github.com/overextended/oxmysql) by [overextended](https://github.com/overextended) — an inspiration for this connector's design. No code has been taken from it.

Obelisk Framework is a product by [LYROS LLC](https://lyros.ch).
