-- sqlfluff:templater:python:context:file_format_name: DUMMY_SCHEMA.DUMMY_FORMAT

CREATE FILE FORMAT IF NOT EXISTS {file_format_name}
TYPE = PARQUET;
