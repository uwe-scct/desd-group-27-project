# Authors:
#   - Lawrence Griffin-Felton: 23035324
#   - Joe Crebbin: 
# Created Date: 02/12/2026
# Last Updated: 02/12/2026

import asyncio
import uuid

from camunda_orchestration_sdk import (
    CamundaAsyncClient,
    ConnectedJobContext,
    JobError,
    MessagePublicationRequest,
    MessagePublicationRequestVariables,
    WorkerConfig,
)

#region Test Data

#endregion

#region Service Tasks
async def create_incident_record(job: ConnectedJobContext) -> dict[str, object]:
    pass
    
async def identify_product(job: ConnectedJobContext) -> dict[str, object]:
    pass

async def identify_affected_orders(job: ConnectedJobContext) -> dict[str, object]:
    pass

async def identify_the_producer(job: ConnectedJobContext) -> dict[str, object]:
    pass

async def record_outcome(job: ConnectedJobContext) -> dict[str, object]:
    pass

async def raise_incident(job: ConnectedJobContext) -> dict[str, object]:
    pass

async def generate_traceability_report(job: ConnectedJobContext) -> dict[str, object]:
    pass

#endregion

#region Send Tasks
async def request_producer_information(job: ConnectedJobContext) -> dict[str, object]:
    pass

async def send_producer_reminder(job: ConnectedJobContext,) -> dict[str, object]:
    pass


async def notify_producer(job: ConnectedJobContext,) -> dict[str, object]:
    pass

#endregion

#region Register Workers
def register_workers(client: CamundaAsyncClient) -> None:
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="create-incident-record", # job_type="ProcessPayment",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Create-IncidentRecord",
        ),
        # Run this callback each time the worker receives a payment job.
        callback=create_incident_record,
        execution_strategy="async",
    ),

#endregion