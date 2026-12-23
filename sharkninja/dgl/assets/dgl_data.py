from collections.abc import Mapping
from typing import Any

from dagster_sling import DagsterSlingTranslator, SlingResource, sling_assets

from dagster import AssetKey, AssetSpec, file_relative_path

replication_config = file_relative_path(
    __file__, "../sling/dgl_replication.yaml"
)


class CustomSlingTranslator(DagsterSlingTranslator):
    def get_asset_spec(
        self, stream_definition: Mapping[str, Any]
    ) -> AssetSpec:
        default_spec = super().get_asset_spec(stream_definition)
        map = {"SHARKEDI/": {"key": "sharkedi_data", "group": "dgl"}}
        return default_spec.replace_attributes(
            key=AssetKey(map[stream_definition["name"]]["key"]),
            group_name=map[stream_definition["name"]]["group"],
        )


@sling_assets(
    replication_config=replication_config,
    dagster_sling_translator=CustomSlingTranslator(),
)
def sharkedi_data(context, sling: SlingResource):
    yield from sling.replicate(context=context)
    for row in sling.stream_raw_logs():
        context.log.info(row)
