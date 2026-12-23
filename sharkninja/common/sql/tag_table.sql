/**
 *  SQLFluff fails to parse this set-tag statement, ergo the `noqa`.
 */
ALTER TABLE {data_set_name} SET TAG
git_hub_repo = 'sharkninjadata/dagster', -- noqa
dagster_job = '{job_name}',
dagster_op = '{op_name}';
