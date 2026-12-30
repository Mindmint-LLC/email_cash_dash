from datetime import datetime, timedelta, timezone

from prefect import get_client
from prefect.client.schemas.filters import FlowRunFilter, DeploymentFilter
import asyncio

# dbt-analytics-master runs every hour. A last run older than this means it has
# stopped, so the data is stale even if that run passed.
MAX_AGE = timedelta(hours=3)


async def get_data_status():
    """True if the latest finished dbt-analytics-master run passed and ended
    within MAX_AGE. Prints the reason when it returns False."""
    async with get_client() as client:
        flow_runs = await client.read_flow_runs(
            limit=1,
            sort="START_TIME_DESC",
            deployment_filter=DeploymentFilter(name={'any_': ["dbt-analytics-master"]}),
            flow_run_filter=FlowRunFilter(state={"name": {"any_": ["Completed", "Failed", "Crashed", "TimedOut"]}})
        )

    if not flow_runs:
        print("No finished dbt-analytics-master run found.")
        return False
    run = flow_runs[0]
    if not run.state.is_completed():
        print(f"Last dbt-analytics-master run {run.name} ended {run.state.name}.")
        return False
    ended = run.end_time or run.start_time
    if ended is None or datetime.now(timezone.utc) - ended > MAX_AGE:
        print(f"Last dbt-analytics-master run {run.name} passed but ended at {ended}, "
              f"more than {MAX_AGE} ago.")
        return False
    return True


if __name__ == "__main__":
    print(asyncio.run(get_data_status()))
