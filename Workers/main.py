# Authors: 
#   - Lawrence Griffin-Felton: 23035324
#   - Joe Crebbin: 23013655
# Created Date: 02/12/2026
# Last Updated: 08/12/2026
# Notes: Code Adjusted Based on Examples Provided in Blackboard
import asyncio
import os
from dotenv import load_dotenv

#region Loads Evnironment Vairables
# Loads the environment variables from .env automcattically
load_dotenv()

# Maps required variables from the environemnt vairables
if not os.getenv("CAMUNDA_REST_ADDRESS") and os.getenv("ZEEBE_REST_ADDRESS"):
    os.environ["CAMUNDA_REST_ADDRESS"] = os.environ["ZEEBE_REST_ADDRESS"]

if not os.getenv("CAMUNDA_CLIENT_ID") and os.getenv("ZEEBE_CLIENT_ID"):
    os.environ["CAMUNDA_CLIENT_ID"] = os.environ["ZEEBE_CLIENT_ID"]

if not os.getenv("CAMUNDA_CLIENT_SECRET") and os.getenv("ZEEBE_CLIENT_SECRET"):
    os.environ["CAMUNDA_CLIENT_SECRET"] = os.environ["ZEEBE_CLIENT_SECRET"]

os.environ.setdefault("CAMUNDA_AUTH_STRATEGY", "OAUTH")

#region loads workers
from camunda_orchestration_sdk import CamundaAsyncClient
import db
from CF1_workers import register_workers as register_cf1_workers
from CF2_workers import register_workers as register_cf2_workers


# Validates required credentials
for key in ("CAMUNDA_REST_ADDRESS", "CAMUNDA_CLIENT_ID", "CAMUNDA_CLIENT_SECRET"):
    if not os.getenv(key):
        raise RuntimeError(f"Missing required environment variable: {key}")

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