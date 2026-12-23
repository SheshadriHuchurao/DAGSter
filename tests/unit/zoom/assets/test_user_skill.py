"""In this module are tests for the module `user_skill`."""

import gzip
import io

import dagster
from sharkninja.zoom.assets import user_skill


def test_user_skills_csv() -> None:
    """Tests the asset `user_skills_csv`."""
    user_skills_json = [
        {
            "next_page_token": "",
            "page_size": 30,
            "user_id": "ezPZWRi9TQaPtUdxoSslfg",
        },
        {
            "next_page_token": "",
            "page_size": 30,
            "total_records": 1,
            "skills": [
                {
                    "skill_id": "sb1YRL8uWRSKnmm768CamWg",
                    "skill_name": "English UK",
                    "skill_type": "text",
                    "skill_category_id": "csde2GXpdQmWdNT2KLo6WNg",
                    "skill_category_name": "Language",
                }
            ],
            "user_id": "FLp-cAjKSDa_xD1ZzIt3Mg",
        },
    ]
    expected_decoded_csv_data = (
        "user_id,skill_id,skill_name,skill_type,max_proficiency_level,"
        "user_proficiency_level,skill_category_id,skill_category_name\r\n"
        "FLp-cAjKSDa_xD1ZzIt3Mg,sb1YRL8uWRSKnmm768CamWg,English UK,text,,,"
        "csde2GXpdQmWdNT2KLo6WNg,Language\r\n"
    )
    context = dagster.build_asset_context()
    io_object = user_skill.user_skills_csv(context, user_skills_json)
    assert isinstance(io_object, io.BytesIO)
    compressed = io_object.read()
    decompressed = gzip.decompress(compressed)
    decoded = decompressed.decode()
    assert decoded == expected_decoded_csv_data
