-- sqlfluff:templater:python:context:stage_name: DUMMY_STAGE
-- sqlfluff:templater:python:context:file_path: dummy-run/ad_insights.json.gz
-- sqlfluff:templater:python:context:file_format: DUMMY_FORMAT

SELECT COUNT(*) AS staged_rows
FROM @{stage_name}/{file_path} (FILE_FORMAT => '{file_format}');
