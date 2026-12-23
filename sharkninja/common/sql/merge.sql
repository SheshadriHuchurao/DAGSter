MERGE INTO {data_set_name}
USING {batch_table_name}
    ON {join_condition}
WHEN NOT MATCHED THEN
    INSERT ({destination_column_names})
    VALUES ({batch_column_names})
WHEN MATCHED THEN
    UPDATE SET {update_assignments};
