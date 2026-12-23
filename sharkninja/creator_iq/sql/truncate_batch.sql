-- sqlfluff:templater:python:context:batch_table_name: DUMMY_BATCH

-- A reused session keeps the batch table, so empty it before each copy.
TRUNCATE TABLE {batch_table_name};
