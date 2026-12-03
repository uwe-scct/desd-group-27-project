# Author: Lawrence Griffin-Felton: 23035324
# Created Date: 02/12/2026
# Last Updated: 02/12/2026
# Notes: Code Adjusted Based on Examples Provided in Blackboard

#region Imports
import asyncio
from importlib import import_module

CamundaAsyncClient = import_module("camunda_orchestration_sdk").CamundaAsyncClient
from workers import register_workers
#endregion

#region Main
async def main() -> None:
    # Reads the cluster address and OAuth credentials from the environment.
    # The async context manager closes the client when the program exits.
    async with CamundaAsyncClient() as client:

        # Registers the job types and their handler functions from workers.py.
        register_workers(client)

        print("Registered Workers. Waiting for Camunda jobs...")

        # Keeps the worker running so it can receive and process jobs.
        await client.run_workers()


if __name__ == "__main__":
    # Start the asyncio event loop when this file is run directly.
    asyncio.run(main())
#endregion