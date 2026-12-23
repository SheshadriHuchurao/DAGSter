"""Unit test for the THIRTEEN_WEEK_PLAN path (SFTP zip -> S3 -> Snowflake)."""

import io
import zipfile

from sharkninja.new_horizons_sftp import _constants, _ingest


def _zip_bytes(member: str, data: bytes) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(member, data)
    return buffer.getvalue()


def test_thirteen_week_plan_to_snowflake_runs(
    asset_context, make_sftp, s3_resource, snowflake_resource
) -> None:
    """The tab-separated CSV inside the ZIP is parsed, uploaded, and loaded."""
    spec = _constants.THIRTEEN_WEEK_PLAN
    sftp = make_sftp(_zip_bytes(spec.zip_member or "", b"COL1\tCOL2\nA\tB\n"))

    _ingest.run(asset_context, spec, sftp, s3_resource, snowflake_resource)

    assert len(s3_resource.client.puts) == 1
    put = s3_resource.client.puts[0]
    assert str(put["Key"]).endswith("THIRTEEN_WEEK_PLAN.csv")

    # Tab parsing splits into real columns (not one mega-column).
    header = str(put["Body"]).splitlines()[0]
    assert "COL1" in header
    assert "COL2" in header

    streamed = snowflake_resource.connection.streamed
    assert any("TRUNCATE TABLE" in sql for sql in streamed)
    assert any("COPY INTO" in sql for sql in streamed)
