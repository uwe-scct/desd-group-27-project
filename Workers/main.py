# Authors: 
#   - Lawrence Griffin-Felton: 23035324
#   - Joe Crebbin: 23013655
# Created Date: 02/12/2026
# Last Updated: 08/12/2026
# Notes: Code Adjusted Based on Examples Provided in Blackboard
import asyncio

from camunda_orchestration_sdk import CamundaAsyncClient

import db
from CF1_workers import register_workers as register_cf1_workers
from CF2_workers import register_workers as register_cf2_workers


async def main() -> None:
    # Create the tables and load the seed data if the database is new.
    db.init_db()
    print(f"Using database {db.DB_PATH}")

    # Read the cluster address and OAuth credentials from the environment.
    # The async context manager closes the client when the program exits.
    async with CamundaAsyncClient() as client:
        # Register the job types and their handler functions from both worker files.
        register_cf1_workers(client)
        register_cf2_workers(client)

        print("CF1 and CF2 workers registered. Waiting for Camunda jobs...")

        # Keep the workers running so they can receive and process jobs.
        await client.run_workers()


if __name__ == "__main__":
    # Start the asyncio event loop when this file is run directly.
    asyncio.run(main())