-- The session sets the database and schema, so the code never names them.
SELECT
    current_database() AS database_name,
    current_schema() AS schema_name;
