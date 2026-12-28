"""
Temporal Worker Entrypoint for the FinOps Swarm.

Registers all workflows and activities with the Temporal server.
Run with: python -m finops_swarm.worker
"""

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from finops_swarm.activities.telemetry import (
    analyze_telemetry_activity,
    full_scan_activity,
)
from finops_swarm.activities.finops_strategy import finops_strategy_activity
from finops_swarm.activities.iac_generator import generate_iac_activity
from finops_swarm.activities.simulator import (
    simulate_remediation_activity,
    validate_simulation_result_activity,
)
from finops_swarm.activities.approval import (
    request_slack_approval_activity,
    notify_approval_result_activity,
)
from finops_swarm.activities.remediation import (
    execute_remediation_activity,
    rollback_activity,
    verify_remediation_activity,
    publish_result_activity,
)
from finops_swarm.workflows.remediation_workflow import RemediationOrchestrator

logger = logging.getLogger(__name__)


async def main() -> None:
    """Connect to Temporal server and start the worker."""
    import os

    temporal_host = os.getenv("TEMPORAL_HOST", "localhost:7233")
    namespace = os.getenv("TEMPORAL_NAMESPACE", "finops-swarm")
    task_queue = os.getenv("TEMPORAL_TASK_QUEUE", "finops-remediation-queue")

    client = await Client.connect(temporal_host, namespace=namespace)

    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[RemediationOrchestrator],
        activities=[
            analyze_telemetry_activity,
            full_scan_activity,
            finops_strategy_activity,
            generate_iac_activity,
            simulate_remediation_activity,
            validate_simulation_result_activity,
            request_slack_approval_activity,
            notify_approval_result_activity,
            execute_remediation_activity,
            rollback_activity,
            verify_remediation_activity,
            publish_result_activity,
        ],
    )

    logger.info(
        f"🚀 FinOps Swarm Worker started. "
        f"Temporal: {temporal_host}, "
        f"Namespace: {namespace}, "
        f"Queue: {task_queue}"
    )

    await worker.run()


def cli() -> None:
    """Console script entrypoint for `finops-worker`."""
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())


if __name__ == "__main__":
    cli()
