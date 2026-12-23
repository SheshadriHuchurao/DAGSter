-- The session's database and schema, for the destination table's name.
SELECT
    current_database() AS database_name,
    current_schema() AS schema_name;
