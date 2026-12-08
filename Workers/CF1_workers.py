# Authors:
#   - Lawrence Griffin-Felton: 23035324
#   - Joe Crebbin: 23013655
# Created Date: 02/12/2026
# Last Updated: 08/12/2026
 
#region Imports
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
 
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

import db
#endregion
 
#region Constants
REMIND_PRODUCER = False
FAIL_PRODUCER_FINDINGDS = False
REMINDER_TIMER = 36
# Values CF2 accepts (its suspension decision table and start form use these)
ISSUE_TYPES = {"allergen", "best_before", "contamination", "other"}
SEVERITIES = {"low", "medium", "high"}
#endregion
 
#region Data Models
@dataclass
class Outcome:
    issue_id: str
    outcome_type: str
    reason: str
    recorded_at: str
    order_number: str | None = None
    product_name: str | None = None
    missing: list[str] = field(default_factory=list)
 
@dataclass
class TraceabilityReport:
    report_id: str
    issue_id: str
    generated_at: str
    # Incident details
    issue_description: str | None
    severity: object
    risk_confirmed: bool | None
    incident_raised_at: str | None
    # Product details
    product_id: str
    product_name: str
    # Producer details
    producer_id: str
    producer_name: str
    producer_email: str
    # Orders to be recalled
    reported_order_number: str | None
    affected_orders: list[str]
    # Other products from the same producer, for the recall team to review
    related_products: list[dict]
    # Contact for the customer who reported the incident
    customer_contact_email: str | None

def _clean_choice(value):
    """Form dropdown values can arrive wrapped in quotes (for example '"allergen"').

    Strips the quotes and lower-cases the text. Returns None if it is not text.
    """
    if not isinstance(value, str):
        return None
    return value.strip().strip("\"'").strip().lower()
#endregion
 
#region Service Tasks
async def create_incident_record(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
 
    # Creates an issue dictionary/Hash 
    issue = {
        "issue_id": variables.get('issue_id'),
        "product_name": variables.get('product_name'),
        "issue_description": variables.get('issue_description'),
        "order_number": variables.get('order_number'),
        "customer_contact_email": variables.get('customer_contact_email'),
        "issue_type": variables.get('issue_type'),
        "issue_severity": False,
        "incident_status": None
    }
 
    # Saves the issue to the incidents table
    db.save_incident(issue)
 
    # Returns issue back to the process
    return issue
    
async def identify_product(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
 
    # Gets the product name
    product_name = variables.get('product_name')
 
    # Searches the products table to get the product ID
    product = db.get_product_by_name(product_name)
    if product is None:
        # Raises a job error if it was unable to find a product
        raise JobError(
            error_code="PRODUCT_IDENTIFY-001",
            message="Unable to find product.",
        )
 
    # Returns product ID
    return {
        "product_id": product["id"]
    }
    
 
async def identify_affected_orders(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    product_id = variables.get("product_id")
    order_number = variables.get("order_number")
 
    # Identify the affected orders
    affected_orders = db.order_ids_for_product(product_id)
 
    #TODO: Check that Order Number Matches with products
    if order_number not in affected_orders:
        raise JobError(
            error_code="PRODUCT_IDENTIFY_ORDERS-002",
            message="Unable to find order number.",
        )
 
    return {
        "affected_orders": affected_orders,
    }
 
async def identify_the_producer(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    product_name = variables.get("product_name")
 
    # Searches the products table, which also holds the producer
    product = db.get_product_by_name(product_name)
    if product is None:
        # Raises a job error if it was unable to find a product
        raise JobError(
            error_code="PRODUCER_IDENTIFY-001",
            message="Unable to find the producer.",
        )
 
    return {
        "producer_name": product["producer_name"],
        "producer_id": product["producer_id"],
        "producer_email": product["producer_email"]
    }    
 
async def record_outcome(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    issue_id = variables.get("issue_id")
 
    if variables.get("riskValid") is False:
        # Not a genuine risk
        outcome_type = "no_genuine_risk"
        reason = "Incident assessed as not a genuine risk."
        missing = []
    else:
        # If called via error boundary
        outcome_type = "identification_failed"
        missing = []
        if not variables.get("product_id"):
            missing.append("product")
        if not variables.get("affected_orders"):
            missing.append("affected orders")
        if not variables.get("producer_id"):
            missing.append("producer")
        reason = (
            f"Unable to identify: {', '.join(missing)}."
            if missing else "Identification failed."
        )
 
    outcome = Outcome(
        issue_id=issue_id,
        outcome_type=outcome_type,
        reason=reason,
        recorded_at=datetime.now(timezone.utc).isoformat(),
        order_number=variables.get("order_number"),
        product_name=variables.get("product_name"),
        missing=missing,
    )
    db.save_outcome(asdict(outcome))
 
    # Keep the incident record in step with the outcome
    db.update_incident(issue_id, incident_status=outcome_type)
 
    return {
        "outcome_type": outcome.outcome_type,
        "outcome_reason": outcome.reason,
        "outcome_recorded_at": outcome.recorded_at,
    }
async def archive_incident(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    issue_id = variables.get("issue_id")
 
    outcome = db.get_outcome(issue_id)
    if outcome is None:
        raise JobError(
            error_code="ARCHIVE_INCIDENT-001",
            message="No recorded outcome found for this incident.",
        )
 
    # Saves a frozen copy of the incident and its outcome to the archive table
    db.save_archive(issue_id, {"incident": db.get_incident(issue_id), "outcome": outcome})
 
    return {"archived": True}
 
async def raise_incident(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    issue_id = variables.get("issue_id")
    raised_at = datetime.now(timezone.utc).isoformat()
 
    # Mark the incident record as raised so it can be picked up for action
    severity = variables.get("issue_severity")
    db.update_incident(
        issue_id,
        incident_status="raised",
        raised_at=raised_at,
        issue_severity=severity if isinstance(severity, str) else None,
    )
 
    print(f"Incident raised for issue {issue_id} (product: {variables.get('product_name')}, order: {variables.get('order_number')})")
 
    # Flag returned to the process so later tasks and gateways can check it
    return {
        "incident_raised": True,
        "incident_raised_at": raised_at,
    }
 
async def generate_traceability_report(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    issue_id = variables.get("issue_id")
    product_name = variables.get("product_name")
 
    # Look up the product and its producer
    product = db.get_product_by_name(product_name)
    if product is None:
        raise JobError(
            error_code="TRACEABILITY_REPORT-001",
            message="Unable to find product for the traceability report.",
        )
 
    # Use the orders found earlier in the process or prior orders if not found
    affected_orders = variables.get("affected_orders") or db.order_ids_for_product(product["id"])
 
    # Producers other products that could be affected
    related_products = db.related_products(product["producer_id"], product["id"])
 
    report = TraceabilityReport(
        report_id=f"TR-{issue_id}",
        issue_id=issue_id,
        generated_at=datetime.now(timezone.utc).isoformat(),
        issue_description=variables.get("issue_description"),
        severity=variables.get("issue_severity"),
        risk_confirmed=variables.get("riskValid"),
        incident_raised_at=variables.get("incident_raised_at"),
        product_id=product["id"],
        product_name=product["name"],
        producer_id=product["producer_id"],
        producer_name=product["producer_name"],
        producer_email=product["producer_email"],
        reported_order_number=variables.get("order_number"),
        affected_orders=affected_orders,
        related_products=related_products,
        customer_contact_email=variables.get("customer_contact_email"),
    )
 
    # Save the report
    db.save_traceability_report(asdict(report))
 
    print(f"Traceability report generated: {report.report_id}")
 
    return {
        "traceability_report_id": report.report_id,
        "traceability_report_generated_at": report.generated_at,
    }
 
#endregion
 
#region Send Tasks
async def initiate_recall_product_process(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    issue_id = variables.get("issue_id")
 
    # CF2 reads lower case values. An unrecognised or missing issue type becomes "other".
    issue_type = _clean_choice(variables.get("issue_type"))
    if issue_type not in ISSUE_TYPES:
        issue_type = "other"
 
    # The severity decides whether CF2 suspends the product, so do not guess it.
    severity = _clean_choice(variables.get("issue_severity"))
    if severity not in SEVERITIES:
        raise JobError(
            error_code="RECALL_INITIATE-001",
            message=f"Severity must be one of {sorted(SEVERITIES)} to start a recall, got {variables.get('issue_severity')!r}.",
        )
 
    # Passes all variables to CF2 model, plus the same values under the names CF2 reads
    cf2_variables = {
        **variables,
        "incidentId": issue_id,
        "productName": variables.get("product_name"),
        "producerId": variables.get("producer_id"),
        "issueType": issue_type,
        "severity": severity,
    }
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="iniate_product_recall",
            correlation_key=issue_id,
            message_id=f"initiate_recall_product_process:{issue_id}",
            time_to_live=60_000,
            variables=MessagePublicationRequestVariables.from_dict(cf2_variables),
        )
    )
 
    print(f"Recall started in CF2 for issue {issue_id} ({issue_type}, {severity})")
 
    return {"recall_product_process_initiated": True}


async def submit_incident_form(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    order_number = variables.get('order_number')
    issue_id = str(uuid.uuid4())
 
    # Publish the issue number as both the correlation key and a message variable.
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="received-incident-form",
            # correlation_key=issue_id,
            message_id=f"create_issue:{order_number}:{issue_id}",
            time_to_live=60_000,
 
            # Include form submission details
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "issue_id": issue_id,
                    "product_name": variables.get('product_name'),
                    "issue_description": variables.get('issue_description'),
                    "order_number": order_number,
                    "customer_contact_email": variables.get('customer_contact_email'),
                    "issue_type": _clean_choice(variables.get("issue_type") or variables.get("select_a8bmub")),
                }
            ),
        )
    )
 
    return {
        "request_sent": True,
        "first_timeout": True,
        'issue_id': issue_id, #added issue id variable to customer process
    }
 
 
async def request_producer_information(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    producer_name = variables.get("producer_name")
    issue_id = variables.get("issue_id")
    order_number = variables.get("order_number")
 
    print(f"Request sent to producer {producer_name}")
 
    # Publish the order number as both the correlation key and a message variable.
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="producer-request-received",
            # correlation_key=issue_id,
            message_id=f"investigate_issue:{order_number}:{issue_id}",
            time_to_live=60_000,
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "issue_id": issue_id,
                    "order_number": order_number,
                    "reminder": False
                }
            ),
        )
    )
 
    return {
        "request_sent": True,
        "first_timeout": True,
    }
 
async def submit_producer_findings(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    issue_id = variables.get("issue_id")
    order_number = variables.get("order_number")
    reminder = variables.get("reminder")
 
    # If Fail to send producer findings constant set true, then don't send message
    if FAIL_PRODUCER_FINDINGDS:
        return 0 
    
    # If REMINDER_PRODUCER Constant is true then it sets program to sleep for REMINDER_TIME in order to allow the reminder message to send
    if REMIND_PRODUCER:
        await asyncio.sleep(REMINDER_TIMER)
 
    print(f"Producer Findings Submitted - producer_issue_findings:{order_number}:{issue_id}:{reminder}")
 
    # Publish the order number as both the correlation key and a message variable.
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="producer-findings",
            correlation_key=issue_id,
            message_id=f"producer_issue_findings:{order_number}:{issue_id}:{reminder}",
            time_to_live=60_000,
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "issue_id": issue_id,
                    "order_number": order_number
                }
            ),
        )
    )
 
async def send_producer_reminder(job: ConnectedJobContext,) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    producer_name = variables.get("producer_name")
    issue_id = variables.get("issue_id")
    order_number = variables.get("order_number")
 
    print(f"Reminder request sent to producer {producer_name}")
 
    # Publish the order number as both the correlation key and a message variable.
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="producer-request-received",
            # correlation_key=issue_id,
            message_id=f"investigate_issue_reminder:{order_number}:{issue_id}",
            time_to_live=60_000,
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "issue_id": issue_id,
                    "order_number": order_number,
                    "reminder": True
                }
            ),
        )
    )
 
    return {
        "reminder_request_sent": True,
        "first_timeout": False,
    }
 
async def notify_submitter(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    issue_id = variables.get("issue_id")
    order_number = variables.get("order_number")
    customer_email = variables.get("customer_contact_email")
 
    print(f"Notification sent to submitter {customer_email}")
 
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="submitter-notified",
            correlation_key=issue_id,
            message_id=f"notify_submitter:{order_number}:{issue_id}",
            time_to_live=60_000,
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "issue_id": issue_id,
                    "order_number": order_number,
                    "outcome_type": variables.get("outcome_type"),
                    "outcome_reason": variables.get("outcome_reason"),
                }
            ),
        )
    )
 
    return {"submitter_notified": True}
 
#endregion
 
#region Register Workers
def register_workers(client: CamundaAsyncClient) -> None:
    # Service Workers
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="create-incident-record",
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
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="record-outcome",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Record-Outcome",
        ),
        # Run this callback each time the worker receives a record outcome job.
        callback=record_outcome,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="create_archive",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Archive-Incident",
        ),
        # Run this callback each time the worker receives an archive job.
        callback=archive_incident,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="raise-incident",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Raise-Incident",
        ),
        # Run this callback each time the worker receives a raise incident job.
        callback=raise_incident,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="generate-traceability-report",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Generate-Traceability-Report",
        ),
        # Run this callback each time the worker receives a traceability report job.
        callback=generate_traceability_report,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            job_type="initiate-recall-product-process",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Initiate-Recall-Product-Process",
        ),
        callback=initiate_recall_product_process,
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
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="notify-submiter",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="Notify-Submitter",
        ),
        # Run this callback each time the worker receives a notify submitter job
        callback=notify_submitter,
        execution_strategy="async",
    )
 
 
 
#endregion
 