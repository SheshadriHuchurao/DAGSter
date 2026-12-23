DROP STAGE IF EXISTS {stage_name};
CREATE STAGE {stage_name}
    URL = 's3://{bucket}/{dir_}/'
    CREDENTIALS = (AWS_KEY_ID = '{key_id}' AWS_SECRET_KEY = '{secret_key}');
