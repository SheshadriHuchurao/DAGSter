-- sqlfluff:templater:python:context:table_name: DUMMY_TABLE

-- NULL means the review was on its product page at the last check of that
-- page. The column is nullable, so existing rows need no rewrite.
ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS removed_at TIMESTAMP_TZ;
