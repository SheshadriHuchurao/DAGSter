-- Adds a column that Kyra sends. The job never drops it: older rows keep
-- their values, and it is NULL for new rows if Kyra stops sending it.

-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE
-- sqlfluff:templater:python:context:column_name: DUMMY_COLUMN

ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {column_name} VARCHAR;
