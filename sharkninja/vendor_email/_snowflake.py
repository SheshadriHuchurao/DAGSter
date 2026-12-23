"""The shared Snowflake client, with its stage over `DAGSTER_AWS_BUCKET`.

The parent stages the legacy bucket, where a COPY would load nothing."""

from typing import ClassVar

from sharkninja.common import constants
from sharkninja.common import snowflake as sn_snowflake
from sharkninja.common import utils
from sharkninja.vendor_email import _feeds, catalog


class Client(sn_snowflake.Client):
    """`sn_snowflake.Client`, staging from `DAGSTER_AWS_BUCKET`."""

    # The one name of the bucket: stage, uploads and logged URIs all use it.
    bucket: ClassVar[str] = constants.NEW_AWS_BUCKET

    def create_table_declare_schema(self) -> None:
        """Creates the schema, a stage over `bucket`, and the table, then
        tags the table. The DDL comes from the catalog's feed record."""
        self.create_and_set_schema()
        self._create_or_replace_stage(
            bucket=self.bucket,
            s3_prefix=str(self._data_set_def.path),
            stage_name=self._stage_name,
            credentials=self._get_aws_credentials(),
        )
        self._execute_common_script("create_tags")
        feeds = {feed.feed_id: feed for feed in catalog.FEEDS}
        sql = _feeds.create_table_sql(
            feeds[str(self._data_set_def.data_set_name)]
        )
        utils.log_sql(self._logger, "Create the feed table", sql)
        self._connection.execute_string(sql)
        self._tag_table()
