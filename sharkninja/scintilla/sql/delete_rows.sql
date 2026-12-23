-- The client commits only when the COPY loaded every staged file.
BEGIN TRANSACTION;

DELETE FROM {table_name}
WHERE {condition};
