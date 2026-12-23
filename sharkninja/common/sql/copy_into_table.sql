COPY INTO {data_set_name}
FROM @{data_set_name}
FILES = ('{file}')
FILE_FORMAT = (
    SKIP_HEADER = 1,
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
);
