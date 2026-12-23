"""Unit test for the WEEKS_OF_SUPPLY path (SFTP zip -> S3 -> Snowflake)."""

import io
import zipfile

from sharkninja.new_horizons_sftp import _constants, _ingest


def _zip_bytes(member: str, data: bytes) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(member, data)
    return buffer.getvalue()


def test_weeks_of_supply_to_snowflake_runs(
    asset_context, make_sftp, s3_resource, snowflake_resource
) -> None:
    """Special-char headers are cleaned, projected, uploaded, and loaded."""
    spec = _constants.WEEKS_OF_SUPPLY
    # Headers carry spaces and () that clean_special_chars must strip so they
    # match the fixed projection.
    raw = (
        b"ITEM CODE\tH305A PROJ AVAILABLE (WOS) WITH SUGGESTED POS\n"
        b"ABC\t12\n"
    )
    sftp = make_sftp(_zip_bytes(spec.zip_member or "", raw))

    _ingest.run(asset_context, spec, sftp, s3_resource, snowflake_resource)

    assert len(s3_resource.client.puts) == 1
    put = s3_resource.client.puts[0]
    assert str(put["Key"]).endswith("WEEKS_OF_SUPPLY.csv")

    header = str(put["Body"]).splitlines()[0]
    assert "ITEM_CODE" in header
    assert "H305A_PROJ_AVAILABLE_WOS_WITH_SUGGESTED_POS" in header

    streamed = snowflake_resource.connection.streamed
    assert any("COPY INTO" in sql for sql in streamed)
    assert any("DELETE FROM" in sql for sql in streamed)
    assert any("INSERT INTO" in sql for sql in streamed)
    # Verify ET date boundary on the DELETE and full-row dedup on INSERT.
    delete_sql = next(sql for sql in streamed if "DELETE FROM" in sql)
    assert "CONVERT_TIMEZONE" in delete_sql
    assert "America/New_York" in delete_sql
    insert_sql = next(sql for sql in streamed if "INSERT INTO" in sql)
    assert "DISTINCT" in insert_sql
