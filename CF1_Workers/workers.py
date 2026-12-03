# Authors:
#   - Lawrence Griffin-Felton: 23035324
#   - Joe Crebbin: 
# Created Date: 02/12/2026
# Last Updated: 04/12/2026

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

from dataclasses import dataclass
#endregion

#region Constants
REMIND_PRODUCER = False
FAIL_PRODUCER_FINDINGDS = False
REMINDER_TIMER = 36
#endregion

#region Test Data
@dataclass
class Producer():
    id: str
    name: str
    email: str

@dataclass
class Product():
    id: str
    name: str
    producer: Producer


# Producers
producers = [
    Producer("P001", "Producer1", "Producer1@email.com"),
    Producer("P002", "Producer2", "Producer2@email.com")
]

# Dictionary of products
products = {prod.name:prod for prod in
    [
        Product("P001", "Pizza", producers[0]),
        Product("P002", "Apple", producers[0]),
        Product("P003", "Cake", producers[0]),
        Product("P004", "Chicken", producers[1])
    ]
}

issues = {}

orders = dict.fromkeys(products.keys())
orders["P001"] = ["O1001", "O1004", "O1005", "O1006"] # Order Numbers
orders["P002"] = ["O1002", "O1007"]
orders["P003"] = ["O1003"]
orders["P004"] = []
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
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="identify-the-product",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Identify-Product",
        ),
        # Run this callback each time the worker receives a payment job.
        callback=identify_product,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="identify-affected-orders",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Identify-Affected-Orders",
        ),
        # Run this callback each time the worker receives a payment job.
        callback=identify_affected_orders,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="identify-the-producer",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Identify-Producer",
        ),
        # Run this callback each time the worker receives a payment job.
        callback=identify_the_producer,
        execution_strategy="async",
    ),

    # Send Task Workers
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="submit-incident-form",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Submit-Incident-Form",
        ),
        # Run this callback each time the worker receives a payment job.
        callback=submit_incident_form,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="request-producer-information",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Request-Producer-Information",
        ),
        # Run this callback each time the worker receives a payment job.
        callback=request_producer_information,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="submit-producer-findings",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Submit-Producer-Findings",
        ),
        # Run this callback each time the worker receives a payment job.
        callback=submit_producer_findings,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="send-producer-reminder",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Send-Producer-Reminder",
        ),
        # Run this callback each time the worker receives a payment job.
        callback=send_producer_reminder,
        execution_strategy="async",
    ),



#endregion