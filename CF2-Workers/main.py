"""
Entry point for the Camunda 8 job workers.

Connects to a locally running Camunda 8 cluster (started via `c8ctl cluster start`)
over the Orchestration Cluster REST API and starts the order-process job workers.
"""

import asyncio

from camunda_orchestration_sdk import CamundaAsyncClient
from workers import register_workers


async def main() -> None:
    # Read the cluster address and OAuth credentials from the environment.
    # The async context manager closes the client when the program exits.
    async with CamundaAsyncClient() as client:
        # Register the job types and their handler functions from workers.py.
        register_workers(client)

        print("Workers registered. Waiting for Camunda jobs...")

        # Keep the worker running so it can receive and process jobs.
        await client.run_workers()


if __name__ == "__main__":
    # Start the asyncio event loop when this file is run directly.
    asyncio.run(main())