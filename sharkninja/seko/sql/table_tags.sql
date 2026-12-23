-- Manual tags only: copying a propagated tag by hand would stop its updates.

SELECT
    tag_database,
    tag_schema,
    tag_name,
    tag_value
FROM TABLE(information_schema.tag_references('{table_name}', 'TABLE'))
WHERE
    level = 'TABLE'
    AND apply_method = 'MANUAL';
