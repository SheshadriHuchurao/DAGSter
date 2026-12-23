-- A feed's table: its record's columns, then the metadata columns.
-- No cluster key: received-date order already prunes the DELETE.

CREATE TABLE IF NOT EXISTS {table_name} (
    {column_definitions}
);
