"""Unit test for the PO_DETAILS ingestion path (SFTP -> S3 -> Snowflake)."""

from sharkninja.new_horizons_sftp import _constants, _ingest


def test_po_details_to_snowflake_runs(
    asset_context, make_sftp, s3_resource, snowflake_resource
) -> None:
    """PO_DETAILS: leading-digit/space columns cleaned, uploaded, loaded."""
    sftp = make_sftp(b"1 COL,Name\n1,A\n")

    _ingest.run(
        asset_context,
        _constants.PO_DETAILS,
        sftp,
        s3_resource,
        snowflake_resource,
    )

    assert len(s3_resource.client.puts) == 1
    put = s3_resource.client.puts[0]
    assert str(put["Key"]).endswith("PO_DETAILS.csv")

    header = str(put["Body"]).splitlines()[0]
    # Leading digit prefixed with "_" and space replaced with "_".
    assert "_1_COL" in header
    assert "NAME" in header

    streamed = snowflake_resource.connection.streamed
    assert any("COPY INTO" in sql for sql in streamed)
    assert any(
        _constants.PO_DETAILS.qualified_table() in sql for sql in streamed
    )
