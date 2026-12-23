import io
import unittest
from unittest import mock
from unittest.mock import MagicMock, patch

from sharkninja.magento.assets import utils


class TestUtils(unittest.TestCase):

    @patch("paramiko.Transport")
    @patch("paramiko.SFTPClient")
    def test_connect_to_sftp_success(self, mock_sftp_client, mock_transport):
        context = MagicMock()
        mock_sftp = MagicMock()
        mock_sftp_client.from_transport.return_value = mock_sftp
        sftp = utils.connect_to_sftp(context, "host", "user", "pass")
        self.assertEqual(sftp, mock_sftp)
        context.log.info.assert_called_with(
            "Connection established successfully!"
        )

    @patch("boto3.client")
    def test_create_s3_client(self, mock_boto_client):
        context = MagicMock()
        mock_client = MagicMock()
        mock_boto_client.return_value = mock_client
        client = utils.create_s3_client(context, "key", "secret")
        self.assertEqual(client, mock_client)

    @patch("snowflake.connector.connect")
    @patch.dict(
        "os.environ",
        {
            "SNOWFLAKE_USER": "user",
            "SNOWFLAKE_PASSWORD": "pass",
            "SNOWFLAKE_ACCOUNT": "acct",
            "SNOWFLAKE_DATABASE": "db",
            "MAGENTO_SCHEMA": "schema",
        },
    )
    def test_connect_to_snowflake(self, mock_connect):
        context = MagicMock()
        conn = MagicMock()
        mock_connect.return_value = conn
        result = utils.connect_to_snowflake(context)
        self.assertEqual(result, conn)
        context.log.info.assert_called_with(
            "Connected to Snowflake successfully!"
        )

    def test_generate_s3_key(self):
        key = utils.generate_s3_key("shark", "orders.csv", "magento")
        self.assertEqual(key, "magento/shark_me_sales/orders.csv")

    def test_determine_group(self):
        self.assertEqual(utils.determine_group("shark_report.csv"), "shark")
        self.assertEqual(utils.determine_group("ninja_sales.csv"), "ninja")
        self.assertIsNone(utils.determine_group("random_file.txt"))

    @patch("sqlparse.split", return_value=["CREATE TABLE test(id INT);"])
    @patch(
        "builtins.open",
        new_callable=mock.mock_open,
        read_data="CREATE TABLE test(id INT);",
    )
    def test_create_snowflake_table(self, mock_open, mock_split):
        context = MagicMock()
        conn = MagicMock()
        cursor = MagicMock()
        conn.cursor.return_value = cursor
        utils.create_snowflake_table(context, conn, "dummy.sql")
        cursor.execute.assert_called_with("CREATE TABLE test(id INT);")


if __name__ == "__main__":
    unittest.main()
