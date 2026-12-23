select
    s3_key,
    etag
from {history_table}
where table_name = '{table_name_literal}';
