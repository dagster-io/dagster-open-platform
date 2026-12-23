# Sling configs for Dagster+ tables

These files copy tables from the Dagster+ production databases into Snowflake, in the US and EU.
Before adding a column or stream, see "Decide whether Snowflake gets the column" in
`runbooks/guides/infrastructure/database-schema-migrations.md`.

- Some columns are left out of the `select` lists on purpose, so check why before adding one.
- `dagster_open_platform_tests/test_sling_configs.py` flags names that look like credentials, and
  `select` lists made only of exclusions or containing `*`. It can't check streams that copy every
  column, or what serialized values hold.
