"""Unit test for the OPEN_PO ingestion path (SFTP -> S3 -> Snowflake)."""

from sharkninja.new_horizons_sftp import _constants, _ingest


def test_open_po_to_snowflake_runs(
    asset_context, make_sftp, s3_resource, snowflake_resource
) -> None:
    """OPEN_PO tab file is projected, uploaded once, and loaded to Snowflake."""
    sftp = make_sftp(b"ITEM_CODE\tORG_CODE\nX\tUS\n")

    _ingest.run(
        asset_context,
        _constants.OPEN_PO,
        sftp,
        s3_resource,
        snowflake_resource,
    )

    assert len(s3_resource.client.puts) == 1
    put = s3_resource.client.puts[0]
    assert str(put["Key"]).endswith("OPEN_PO.csv")
    assert str(put["Key"]).startswith(f"{_constants.S3_PREFIX}/")

    header = str(put["Body"]).splitlines()[0]
    assert "ITEM_CODE" in header
    assert _constants.INGEST_TIMESTAMP_COLUMN in header

    streamed = snowflake_resource.connection.streamed
    assert any("CREATE OR REPLACE STAGE" in sql for sql in streamed)
    assert any("TRUNCATE TABLE" in sql for sql in streamed)
    assert any("COPY INTO" in sql for sql in streamed)
    assert any(
        "CREATE TABLE IF NOT EXISTS" in sql
        for sql in snowflake_resource.connection.executed
    )
