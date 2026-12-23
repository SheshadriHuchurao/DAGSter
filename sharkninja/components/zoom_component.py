"""Custom Zoom Dagster Dlt Component"""

import os
from collections.abc import Sequence

from dagster_dlt import DltLoadCollectionComponent
from dagster_dlt.asset_decorator import build_dlt_asset_specs, dlt_assets
from dagster_dlt.components.dlt_load_collection.component import (
    DltComponentTranslator,
    DltLoadSpecModel,
)

import dagster as dg
from dagster import DefaultScheduleStatus
from sharkninja.common import env_id
from sharkninja.common.constants import DLT_ENV_VAR_MAPPING
from sharkninja.common.utils import rename_env_vars
from sharkninja.defs.zoom.common import get_dlt_method
from sharkninja.defs.zoom.constants import (
    DAILY_PARTITIONS_DEF,
    DEFAULT_RETRY_POLICY,
)


class CustomDltZoomComponent(DltLoadCollectionComponent, dg.Resolvable):
    """
    Custom DLT Component built for Zoom that adds job and schedule definitions to
    build_defs function.
    """

    loads: Sequence[DltLoadSpecModel]

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Overwrites default method to send parameters into sources and created
        jobs and schedules in addition to assets
        """
        assets = []
        jobs = []
        schedules = []
        hour = 0

        for load in self.loads:
            translator = DltComponentTranslator(self, load)

            def _make_dlt_assets_def(
                load: DltLoadSpecModel, translator: DltComponentTranslator
            ):
                @dlt_assets(
                    dlt_source=load.source,
                    dlt_pipeline=load.pipeline,
                    name=f"dlt_assets_{load.source.name}_{load.pipeline.dataset_name}",
                    dagster_dlt_translator=translator,
                    partitions_def=DAILY_PARTITIONS_DEF,
                    backfill_policy=dg.BackfillPolicy.single_run(),
                )
                def dlt_assets_def(
                    context: dg.AssetExecutionContext,
                ):
                    rename_env_vars(env_var_mapping=DLT_ENV_VAR_MAPPING)
                    specs = build_dlt_asset_specs(
                        dlt_source=load.source,
                        dlt_pipeline=load.pipeline,
                        dagster_dlt_translator=translator,
                    )
                    method_path = specs[0].metadata["method"]
                    context.log.info(f"Using method {method_path}")

                    new_source = get_dlt_method(path=method_path)
                    partitioned_source = new_source(
                        start_date=context.partition_key_range.start,
                        end_date=context.partition_key_range.end,
                        logger=context.log,
                        account_id=os.environ["ZOOM_ACCOUNT_ID"],
                        client_id=os.environ["ZOOM_CLIENT_ID"],
                        client_secret=os.environ["ZOOM_CLIENT_SECRET"],
                    )
                    yield from self.dlt_pipeline_resource.run(
                        context=context, dlt_source=partitioned_source
                    )

                return dlt_assets_def

            load_assets = _make_dlt_assets_def(load, translator)
            assets.append(load_assets)
            # pylint: disable=assignment-from-no-return
            load_job = dg.define_asset_job(
                name=f"dlt_job_{load.source.name}_{load.pipeline.dataset_name}",
                selection=[load_assets],
                tags={"domain": "zoom"},
                op_retry_policy=DEFAULT_RETRY_POLICY,
            )
            # pylint: enable=assignment-from-no-return
            jobs.append(load_job)

            load_schedule = dg.build_schedule_from_partitioned_job(
                job=load_job,
                default_status=getattr(
                    env_id,
                    "default_schedule_status",
                    DefaultScheduleStatus.RUNNING,
                ),
                hour_of_day=hour,
                name=f"dlt_schedule_{load.source.name}_{load.pipeline.dataset_name}",
            )

            schedules.append(load_schedule)
            hour += 1
        return dg.Definitions(assets=assets, jobs=jobs, schedules=schedules)
