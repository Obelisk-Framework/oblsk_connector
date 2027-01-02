# oblsk_connector

Node sidecar for the Obelisk MySQL and PostgreSQL connectors.

## Optional query profiling

Set `OBELISK_CONNECTOR_PROFILE=1` in the sidecar process environment to emit a
structured profile line for each completed query or transaction:

```bash
OBELISK_CONNECTOR_PROFILE=1 npm start
```

Each line reports the operation, driver, elapsed milliseconds, outcome, and a
count. Query counts are returned rows or affected rows; transaction counts are
submitted statements. Profile lines do not contain SQL text or parameter
values. Profiling is disabled when the environment variable is unset or set to
another value.
