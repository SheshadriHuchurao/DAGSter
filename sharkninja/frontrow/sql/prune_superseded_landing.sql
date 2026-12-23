-- Keeps one file version for each scope in the landing table.
-- A failed run leaves a batch the retry would double. See frontrow.md.

-- Never scope on the report date. A file whose date is NULL would lose to
-- an unrelated newer file, and go before validation. See frontrow.md.

-- sqlfluff:templater:python:context:table_name: DUMMY_LANDING
-- sqlfluff:templater:python:context:scope_expression: source_filename
-- sqlfluff:templater:python:context:scope_reference: superseded.source_filename

DELETE FROM {table_name} AS superseded
USING (
    SELECT
        {scope_expression} AS scope,
        max(_source_modified_at) AS version
    FROM {table_name}
    GROUP BY 1
) AS newest
WHERE
    {scope_reference} = newest.scope
    AND superseded._source_modified_at < newest.version;
