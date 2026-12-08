# Authors:
#   - Lewis McManus
#   - Sunil Patel
# Created Date: 02/12/2026
# Last Updated: 08/12/2026


#region imports
from datetime import datetime, timezone

from camunda_orchestration_sdk import (
    CamundaAsyncClient,
    ConnectedJobContext,
    JobError,
    MessagePublicationRequest,
    MessagePublicationRequestVariables,
    WorkerConfig,
)

import db
#endregion

#region Message names
#MUST match the message names set in Modeler 
MSG_CUSTOMER_NOTIFICATION = "customer_notification_lm"  # Customer pool start event
MSG_PRODUCER_NOTIFICATION = "producer_notification_lm"  # Producer pool start event
MSG_CUSTOMER_CONFIRMATION = "customer_confirmation_lm"  # catch events, customer subprocess
MSG_PRODUCER_CONFIRMATION = "producer_confirmation_lm"  # catch events, producer subprocess

MESSAGE_TTL_MS = 60_000



#region Helpers 

def _require(variables: dict, *names: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for name in names:
        value = variables.get(name)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be a non-empty string")
        values[name] = value.strip()
    return values
    #Return the named variables as stripped strings, or raise ValueError


def _customer_email(customer_id: str) -> str | None:
    return db.customer_email(customer_id)
#Return the customer's contact email from the order records, if any.


async def _publish(
    job: ConnectedJobContext,
    name: str,
    correlation_key: str,
    variables: dict[str, object],
) -> None:
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name=name,
            correlation_key=correlation_key,
            message_id=f"{name}:{correlation_key}:{job.job_key}",
            time_to_live=MESSAGE_TTL_MS,
            variables=MessagePublicationRequestVariables.from_dict(variables),
        )
    )
    job.log.info(f"Published {name} (key {correlation_key})")
#Publish a message. The job key makes retries safe without blocking reruns.


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()

#endregion

#region service tasks
#  BRFN pool: service tasks 

async def suspend_product(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    values = _require(variables, "incidentId", "productName", "producerId")
    suspended_at = _now()

    db.suspend_product(values["productName"], values["producerId"], values["incidentId"], suspended_at)

    job.log.info(f"Suspended {values['productName']} ({values['producerId']})")
    return {"productSuspended": True, "suspendedAt": suspended_at}
#Job type: suspend-product. Element: Temporarily Suspend Product From Sale.
#Marks the product as suspended in the product catalogue, so it can no longer be ordered. Safe to run twice for the same product.


async def identify_affected_customers(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    product_name = variables.get("productName")
    producer_id = variables.get("producerId")

    for name, value in (("productName", product_name), ("producerId", producer_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} must be a non-empty string")

    affected_orders, affected_customers = db.affected_orders_and_customers(
        product_name.strip(), producer_id.strip()
    )

    job.log.info(
        f"{product_name} ({producer_id}): {len(affected_orders)} order(s), "
        f"{len(affected_customers)} customer(s) affected"
    )

    return {
        "affectedCustomers": affected_customers,
        "affectedOrders": affected_orders,
    }
#Job type: identify-affected-customers. Element: Identify Affected Customers.
#Finds every order containing the affected product from the affected producer and returns the distinct customers.


async def record_communications(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    incident_id = _require(variables, "incidentId")["incidentId"]
    results = variables.get("notificationResults") or []
    producer_outcome = variables.get("producerOutcome")
    recorded_at = _now()

    new_records = [
        {
            "incident_id": incident_id,
            "stakeholder": "customer",
            "stakeholder_id": r.get("customerId"),
            "outcome": r.get("outcome"),
            "recorded_at": recorded_at,
        }
        for r in results
    ]
    new_records.append(
        {
            "incident_id": incident_id,
            "stakeholder": "producer",
            "stakeholder_id": variables.get("producerId"),
            "outcome": producer_outcome,
            "recorded_at": recorded_at,
        }
    )

    db.save_notification_records(new_records)

    flagged = [r["stakeholder_id"] for r in new_records if r["outcome"] == "flagged"]
    job.log.info(f"Recorded {len(new_records)} communication(s); {len(flagged)} flagged")

    return {
        "communicationsRecorded": len(new_records),
        "flaggedStakeholders": flagged,
    }
#Job type: record-communications. Element: Record Stakeholder Communications and Results.
#Writes one record per customer plus the producer to the notification records, and returns which customers could not be reached so the reviewer can follow up.


async def update_recall_record(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    incident_id = _require(variables, "incidentId")["incidentId"]

    db.save_recall_record(
        incident_id,
        {
            "product_name": variables.get("productName"),
            "producer_id": variables.get("producerId"),
            "issue_type": variables.get("issueType"),
            "severity": variables.get("severity"),
            "product_suspended": variables.get("productSuspended", False),
            "affected_customers": variables.get("affectedCustomers", []),
            "affected_orders": variables.get("affectedOrders", []),
            "notification_results": variables.get("notificationResults", []),
            "producer_outcome": variables.get("producerOutcome"),
            "review_decision": variables.get("reviewDecision"),
            "reviewer_name": variables.get("reviewerName"),
            "review_notes": variables.get("reviewNotes"),
            "closed_at": _now(),
        },
    )

    job.log.info(f"Recall record saved for {incident_id}")
    return {"recallRecordSaved": True}
#Job type: update-recall-record. Element: Create / Update Record.
#Creates or updates the single record for this incident in the recall records.

#endregion

#region Send Tasks
#  BRFN pool: send tasks (each has a Notification Error boundary) 

async def send_customer_notification(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    ids = _require(variables, "incidentId", "customerId")
    incident_id, customer_id = ids["incidentId"], ids["customerId"]

    email = _customer_email(customer_id)
    if email is None:
        job.log.warning(f"No contact email for {customer_id}: throwing SEND_FAILED")
        raise JobError(
            error_code="SEND_FAILED",
            message=f"No contact email on record for customer {customer_id}",
        )

    await _publish(
        job,
        MSG_CUSTOMER_NOTIFICATION,
        f"{incident_id}-{customer_id}",
        {
            "incidentId": incident_id,
            "customerId": customer_id,
            "productName": variables.get("productName", ""),
            "notificationMessage": variables.get("notificationMessage", ""),
            "contactMethod": "email",
        },
    )
    return {"notificationSentAt": _now(), "notificationSentTo": email}
#Job type: send-customer-notification. Element: Send Customer Notification.
#Fails with SEND_FAILED if there is no contact email on record

async def send_producer_notification(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    ids = _require(variables, "incidentId", "producerId")
    incident_id, producer_id = ids["incidentId"], ids["producerId"]

    await _publish(
        job,
        MSG_PRODUCER_NOTIFICATION,
        f"{incident_id}-{producer_id}",
        {
            "incidentId": incident_id,
            "producerId": producer_id,
            "productName": variables.get("productName", ""),
            "contactMethod": "email",
        },
    )
    return {"notificationSentAt": _now()}
#Job type: send-producer-notification. Element: Send Producer Notification

#endregion

#region Call Tasks 
#  BRFN pool: "Call User as Alternative" message throw events 
# The call uses a DIFFERENT correlation key from the notification.

async def call_customer(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    ids = _require(variables, "incidentId", "customerId")
    incident_id, customer_id = ids["incidentId"], ids["customerId"]

    await _publish(
        job,
        MSG_CUSTOMER_NOTIFICATION,
        f"{incident_id}-{customer_id}-call",
        {
            "incidentId": incident_id,
            "customerId": customer_id,
            "productName": variables.get("productName", ""),
            "notificationMessage": variables.get("notificationMessage", ""),
            "contactMethod": "phone",
        },
    )
    return {"calledAt": _now()}
#Job type: call-customer. Element: Call User as Alternative (customer side)

async def call_producer(job: ConnectedJobContext) -> dict[str, object]:
   
    variables = job.variables.to_dict()
    ids = _require(variables, "incidentId", "producerId")
    incident_id, producer_id = ids["incidentId"], ids["producerId"]

    await _publish(
        job,
        MSG_PRODUCER_NOTIFICATION,
        f"{incident_id}-{producer_id}-call",
        {
            "incidentId": incident_id,
            "producerId": producer_id,
            "productName": variables.get("productName", ""),
            "contactMethod": "phone",
        },
    )
    return {"calledAt": _now()}
# Job type: call-producer. Element: Call User as Alternative (producer side)

#endregion

#region External Pools
#  External pools: message end events 

async def confirm_disposal(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    ids = _require(variables, "incidentId", "customerId")
    incident_id, customer_id = ids["incidentId"], ids["customerId"]

    await _publish(
        job,
        MSG_CUSTOMER_CONFIRMATION,
        f"{incident_id}-{customer_id}",
        {"disposalMethod": variables.get("disposalMethod", "")},
    )
    return {"confirmationSentAt": _now()}
#Job type: confirm-disposal. Element: Send Recalled Products Back (Customer pool)


async def confirm_cancellation(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    ids = _require(variables, "incidentId", "producerId")
    incident_id, producer_id = ids["incidentId"], ids["producerId"]

    await _publish(
        job,
        MSG_PRODUCER_CONFIRMATION,
        f"{incident_id}-{producer_id}",
        {"deliveriesCancelled": variables.get("deliveriesCancelled", False)},
    )
    return {"confirmationSentAt": _now()}
#Job type: confirm-cancellation. Element: Send Cancellation Confirmation (Producer pool)


def _register(client: CamundaAsyncClient, job_type: str, callback) -> None:
    client.create_job_worker(
        config=WorkerConfig(
            job_type=job_type,
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name=f"brfn-{job_type}",
        ),
        callback=callback,
        execution_strategy="async",
    )
# Register one worker. Keeps the settings identical for every job type


def register_workers(client: CamundaAsyncClient) -> None:
#   Called once by main.py. One line per job type.
    _register(client, "suspend-product", suspend_product)
    _register(client, "identify-affected-customers", identify_affected_customers)
    _register(client, "record-communications", record_communications)
    _register(client, "update-recall-record", update_recall_record)
    _register(client, "send-customer-notification", send_customer_notification)
    _register(client, "send-producer-notification", send_producer_notification)
    _register(client, "call-customer", call_customer)
    _register(client, "call-producer", call_producer)
    _register(client, "confirm-disposal", confirm_disposal)
    _register(client, "confirm-cancellation", confirm_cancellation)

#endregion