"""hello world example for this bootstrap project"""

import dagster


@dagster.asset()
def hello_world(
    context: dagster.AssetExecutionContext,
) -> None:
    """Hello world project for copying when starting new codebases"""
    context.log.info("hello world !!!!")
