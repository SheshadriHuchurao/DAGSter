SELECT COALESCE(SUM(row_count), 0) AS row_count
FROM
    TABLE(
        information_schema.copy_history(
            table_name => '{table_name}',
            start_time => DATEADD(DAY, -13, CURRENT_TIMESTAMP())
        )
    )
WHERE
    -- The object is named for its root run, so its name is unique with or
    -- without the stage path in front of it.
    ENDSWITH(file_name, '{object_name}')
    AND status = 'Loaded';
