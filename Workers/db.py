# Authors:
#   - Lawrence Griffin-Felton: 23035324
#   - Joe Crebbin: 23013655
#   - Lewis McManus: 23024669
#   - Sunil Patel: 22028438
# Created Date: 07/12/2026
# Last Updated: 09/12/2026
# Shared SQLite database for the CF1 and CF2 workers.


import json
import os
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

DB_PATH = Path(os.environ.get("BRFN_DB_PATH", Path(__file__).with_name("brfn.db")))

# Bump this when the schema changes. init_db refuses to use a database built
# with an older layout, because CREATE TABLE IF NOT EXISTS would not update it.
SCHEMA_VERSION = 3

SCHEMA = """
CREATE TABLE IF NOT EXISTS producers (
    id    TEXT PRIMARY KEY,
    name  TEXT NOT NULL,
    email TEXT
);

-- The product catalogue. CF2 marks a product as suspended here.
CREATE TABLE IF NOT EXISTS products (
    id           TEXT PRIMARY KEY,
    name         TEXT NOT NULL,
    producer_id  TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'active',
    suspended_by TEXT,
    suspended_at TEXT,
    UNIQUE (name, producer_id)
);

-- "Customer Records" in the CF2 model. One email per customer, not per order.
CREATE TABLE IF NOT EXISTS customers (
    id    TEXT PRIMARY KEY,
    email TEXT
);

CREATE TABLE IF NOT EXISTS orders (
    order_id    TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers (id)
);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders (customer_id);

CREATE TABLE IF NOT EXISTS order_items (
    order_id   TEXT NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    product_id TEXT NOT NULL REFERENCES products (id),
    PRIMARY KEY (order_id, product_id)
);
CREATE INDEX IF NOT EXISTS idx_order_items_product ON order_items (product_id);

-- CF1: one row per incident, from the report through to its outcome and archive.
-- A not-genuine or failed incident gets outcome_reason / outcome_recorded_at / missing
-- (its outcome type is incident_status), then archived_at once it is archived.
-- A genuine one gets raised_at and its traceability_report (JSON).
CREATE TABLE IF NOT EXISTS incidents (
    issue_id               TEXT PRIMARY KEY,
    product_name           TEXT,
    producer_id            TEXT,
    issue_description      TEXT,
    order_number           TEXT,
    customer_contact_email TEXT,
    issue_type             TEXT,
    issue_severity         TEXT,
    incident_status        TEXT,
    created_at             TEXT NOT NULL,
    raised_at              TEXT,
    outcome_reason         TEXT,
    outcome_recorded_at    TEXT,
    missing                TEXT NOT NULL DEFAULT '[]',
    archived_at            TEXT,
    traceability_report    TEXT
);

-- CF2: one row per stakeholder per incident ("Notification Records").
-- customer_outcome: "disposed" or "returned" (from the customer's form), or "flagged"
-- if they never confirmed. Empty on the producer's row.
CREATE TABLE IF NOT EXISTS notification_records (
    incident_id      TEXT NOT NULL,
    stakeholder      TEXT NOT NULL,
    stakeholder_id   TEXT NOT NULL DEFAULT '',
    customer_outcome TEXT,
    recorded_at      TEXT NOT NULL,
    PRIMARY KEY (incident_id, stakeholder, stakeholder_id)
);

-- CF2: one row per recall ("Recall Records"). The product, producer, issue type and
-- severity are on the incident; who was notified is in notification_records.
CREATE TABLE IF NOT EXISTS recall_records (
    incident_id       TEXT PRIMARY KEY REFERENCES incidents (issue_id),
    product_suspended INTEGER NOT NULL DEFAULT 0,
    affected_orders   TEXT NOT NULL DEFAULT '[]',
    review_decision   TEXT,
    reviewer_name     TEXT,
    review_notes      TEXT,
    closed_at         TEXT
);
"""

# Data seeding
# Loaded only into empty tables. The producers, products and order numbers are the
# CF1 test data. The customers and emails are placeholders so that CF2 has someone
# to notify.

SEED_PRODUCERS = [
    ("prod-001", "Producer1", "Producer1@email.com"),
    ("prod-002", "Producer2", "Producer2@email.com"),
]

SEED_PRODUCTS = [
    ("P001", "Pizza", "prod-001"),
    ("P002", "Apple", "prod-001"),
    ("P003", "Cake", "prod-001"),
    ("P004", "Chicken", "prod-002"),
]

SEED_CUSTOMERS = [
    ("C001", "customer1@example.com"),
    ("C002", "customer2@example.com"),
    ("C003", "customer3@example.com"),
    ("C004", "customer4@example.com"),
    ("C005", None),  # no email: exercises CF2's SEND_FAILED path
    ("C006", "customer6@example.com"),
]

# order_id, customer_id, product_id
SEED_ORDERS = [
    ("O1001", "C001", "P001"),
    ("O1002", "C002", "P002"),
    ("O1003", "C003", "P003"),
    ("O1004", "C001", "P001"),  # repeat customer
    ("O1005", "C004", "P001"),
    ("O1006", "C005", "P001"),
    ("O1007", "C006", "P002"),
]


_ready = False


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _open() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db() -> None:
    """Create the tables if they are missing and load the seed data into empty ones."""
    global _ready
    conn = _open()
    try:
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        has_tables = conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'").fetchone()[0]
        if has_tables and version != SCHEMA_VERSION:
            raise RuntimeError(
                f"{DB_PATH} uses an older table layout (version {version}, expected {SCHEMA_VERSION}). "
                "Delete the file and restart the workers to create a fresh one."
            )

        # WAL lets a second process read while this one writes.
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(SCHEMA)
        conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

        if conn.execute("SELECT COUNT(*) FROM producers").fetchone()[0] == 0:
            conn.executemany("INSERT INTO producers (id, name, email) VALUES (?, ?, ?)", SEED_PRODUCERS)
        if conn.execute("SELECT COUNT(*) FROM products").fetchone()[0] == 0:
            conn.executemany("INSERT INTO products (id, name, producer_id) VALUES (?, ?, ?)", SEED_PRODUCTS)
        if conn.execute("SELECT COUNT(*) FROM customers").fetchone()[0] == 0:
            conn.executemany("INSERT INTO customers (id, email) VALUES (?, ?)", SEED_CUSTOMERS)
        if conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0:
            for order_id, customer_id, product_id in SEED_ORDERS:
                conn.execute("INSERT INTO orders (order_id, customer_id) VALUES (?, ?)", (order_id, customer_id))
                conn.execute(
                    "INSERT INTO order_items (order_id, product_id) VALUES (?, ?)", (order_id, product_id)
                )
        conn.commit()
    finally:
        conn.close()
    _ready = True


@contextmanager
def connect():
    """Open a connection that commits on success and rolls back on any error."""
    if not _ready:
        init_db()
    conn = _open()
    try:
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


def _json_list(text: str | None) -> list:
    return json.loads(text) if text else []

def get_product_by_name(name) -> dict | None:
    """Return the product with its producer details, or None if it is not listed."""
    if not isinstance(name, str):
        return None
    with connect() as conn:
        row = conn.execute(
            """
            SELECT p.id, p.name, p.producer_id, p.status,
                   pr.name AS producer_name, pr.email AS producer_email
            FROM products p
            JOIN producers pr ON pr.id = p.producer_id
            WHERE p.name = ?
            ORDER BY p.rowid
            LIMIT 1
            """,
            (name,),
        ).fetchone()
    return dict(row) if row else None


def _orders_for(conn: sqlite3.Connection, product_name: str, producer_id: str) -> list[sqlite3.Row]:
    """Orders containing the product from the producer, in the order they were stored."""
    return conn.execute(
        """
        SELECT o.order_id, o.customer_id
        FROM orders o
        WHERE EXISTS (
            SELECT 1 FROM order_items i
            JOIN products p ON p.id = i.product_id
            WHERE i.order_id = o.order_id
              AND p.name = ? COLLATE NOCASE
              AND p.producer_id = ? COLLATE NOCASE
        )
        ORDER BY o.rowid
        """,
        (product_name, producer_id),
    ).fetchall()


def _order_ids_for_product_id(conn: sqlite3.Connection, product_id: str) -> list[str]:
    rows = conn.execute(
        """
        SELECT o.order_id FROM orders o
        JOIN order_items i ON i.order_id = o.order_id
        WHERE i.product_id = ?
        ORDER BY o.rowid
        """,
        (product_id,),
    ).fetchall()
    return [r["order_id"] for r in rows]


def order_ids_for_product(product_id: str) -> list[str]:
    """Order numbers that contain the product (CF1: the affected orders)."""
    with connect() as conn:
        return _order_ids_for_product_id(conn, product_id)


def related_products(producer_id: str, exclude_product_id: str) -> list[dict]:
    """Other products from the same producer, each with its order numbers."""
    with connect() as conn:
        products = conn.execute(
            "SELECT id, name FROM products WHERE producer_id = ? AND id != ? ORDER BY rowid",
            (producer_id, exclude_product_id),
        ).fetchall()
        return [
            {
                "product_id": p["id"],
                "product_name": p["name"],
                "orders": _order_ids_for_product_id(conn, p["id"]),
            }
            for p in products
        ]


def affected_orders_and_customers(product_name: str, producer_id: str) -> tuple[list[str], list[str]]:
    """Order numbers and the distinct customers behind them (CF2: who to notify)."""
    with connect() as conn:
        rows = _orders_for(conn, product_name, producer_id)
    orders = [r["order_id"] for r in rows]
    customers: list[str] = []
    for r in rows:
        if r["customer_id"] not in customers:
            customers.append(r["customer_id"])
    return orders, customers


def customer_email(customer_id: str) -> str | None:
    """The customer's contact email, if one is on record."""
    with connect() as conn:
        row = conn.execute(
            "SELECT email FROM customers WHERE id = ? AND email IS NOT NULL AND email != ''",
            (customer_id,),
        ).fetchone()
    return row["email"] if row else None


def suspend_product(product_name: str, producer_id: str, incident_id: str, suspended_at: str) -> None:
    """Mark a product as suspended. Safe to run twice. Unlisted products are added."""
    with connect() as conn:
        cur = conn.execute(
            """
            UPDATE products
            SET status = 'suspended', suspended_by = ?, suspended_at = ?
            WHERE name = ? COLLATE NOCASE AND producer_id = ? COLLATE NOCASE
            """,
            (incident_id, suspended_at, product_name, producer_id),
        )
        if cur.rowcount == 0:
            # Not in the catalogue yet: record it as suspended anyway.
            conn.execute(
                """
                INSERT INTO products (id, name, producer_id, status, suspended_by, suspended_at)
                VALUES (?, ?, ?, 'suspended', ?, ?)
                """,
                (f"U-{uuid.uuid4().hex[:8]}", product_name, producer_id, incident_id, suspended_at),
            )


# CF1
_INCIDENT_FIELDS = {
    "product_name",
    "producer_id",
    "issue_description",
    "order_number",
    "customer_contact_email",
    "issue_type",
    "issue_severity",
    "incident_status",
    "raised_at",
}


def save_incident(issue: dict) -> None:
    """Create the incident row (or reset it if the create job is retried)."""
    severity = issue.get("issue_severity")
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO incidents (issue_id, product_name, issue_description, order_number,
                                   customer_contact_email, issue_type, issue_severity,
                                   incident_status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (issue_id) DO UPDATE SET
                product_name = excluded.product_name,
                issue_description = excluded.issue_description,
                order_number = excluded.order_number,
                customer_contact_email = excluded.customer_contact_email,
                issue_type = excluded.issue_type,
                issue_severity = excluded.issue_severity,
                incident_status = excluded.incident_status
            """,
            (
                issue["issue_id"],
                issue.get("product_name"),
                issue.get("issue_description"),
                issue.get("order_number"),
                issue.get("customer_contact_email"),
                issue.get("issue_type"),
                severity if isinstance(severity, str) else None,  # the process starts it as False
                issue.get("incident_status"),
                _now(),
            ),
        )


def update_incident(issue_id: str, **fields) -> bool:
    """Change fields on an incident. Returns False if the incident does not exist."""
    unknown = set(fields) - _INCIDENT_FIELDS
    if unknown:
        raise ValueError(f"Unknown incident fields: {sorted(unknown)}")
    if not fields:
        return False
    assignments = ", ".join(f"{column} = ?" for column in fields)  # names are whitelisted above
    with connect() as conn:
        cur = conn.execute(
            f"UPDATE incidents SET {assignments} WHERE issue_id = ?",
            (*fields.values(), issue_id),
        )
    return cur.rowcount > 0


def get_incident(issue_id: str) -> dict | None:
    with connect() as conn:
        row = conn.execute("SELECT * FROM incidents WHERE issue_id = ?", (issue_id,)).fetchone()
    if row is None:
        return None
    incident = dict(row)
    incident["missing"] = _json_list(incident["missing"])
    if incident["traceability_report"]:
        incident["traceability_report"] = json.loads(incident["traceability_report"])
    return incident


def record_outcome(issue_id: str, outcome_type: str, reason: str, recorded_at: str,
                   missing: list[str] | None = None) -> bool:
    """Record why an incident ended without a recall. The outcome type becomes its status."""
    with connect() as conn:
        cur = conn.execute(
            """
            UPDATE incidents
            SET incident_status = ?, outcome_reason = ?, outcome_recorded_at = ?, missing = ?
            WHERE issue_id = ?
            """,
            (outcome_type, reason, recorded_at, json.dumps(missing or []), issue_id),
        )
    return cur.rowcount > 0


def archive_incident(issue_id: str, archived_at: str | None = None) -> str | None:
    """Mark an incident with a recorded outcome as archived.

    Returns the archive time, or None if the incident has no recorded outcome.
    Archiving twice keeps the latest time.
    """
    archived_at = archived_at or _now()
    with connect() as conn:
        cur = conn.execute(
            "UPDATE incidents SET archived_at = ? WHERE issue_id = ? AND outcome_recorded_at IS NOT NULL",
            (archived_at, issue_id),
        )
    return archived_at if cur.rowcount > 0 else None


def save_traceability_report(issue_id: str, report: dict) -> bool:
    """Attach the traceability report to its incident. Returns False if there is no such incident."""
    with connect() as conn:
        cur = conn.execute(
            "UPDATE incidents SET traceability_report = ? WHERE issue_id = ?",
            (json.dumps(report), issue_id),
        )
    return cur.rowcount > 0


def get_traceability_report(issue_id: str) -> dict | None:
    with connect() as conn:
        row = conn.execute(
            "SELECT traceability_report FROM incidents WHERE issue_id = ?", (issue_id,)
        ).fetchone()
    return json.loads(row["traceability_report"]) if row and row["traceability_report"] else None


# CF2

def save_notification_records(records: list[dict]) -> None:
    """Save one row per stakeholder. Running the same incident again replaces its rows."""
    with connect() as conn:
        conn.executemany(
            """
            INSERT INTO notification_records (incident_id, stakeholder, stakeholder_id, customer_outcome, recorded_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (incident_id, stakeholder, stakeholder_id) DO UPDATE SET
                customer_outcome = excluded.customer_outcome,
                recorded_at = excluded.recorded_at
            """,
            [
                (
                    r["incident_id"],
                    r["stakeholder"],
                    r.get("stakeholder_id") or "",
                    r.get("customer_outcome"),
                    r["recorded_at"],
                )
                for r in records
            ],
        )


def get_notification_records(incident_id: str) -> list[dict]:
    with connect() as conn:
        rows = conn.execute(
            "SELECT * FROM notification_records WHERE incident_id = ? ORDER BY rowid", (incident_id,)
        ).fetchall()
    return [dict(r) for r in rows]


def save_recall_record(incident_id: str, fields: dict) -> None:
    """Create or update the single recall record for a CF1 incident."""
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO recall_records (incident_id, product_suspended, affected_orders,
                                        review_decision, reviewer_name, review_notes, closed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (incident_id) DO UPDATE SET
                product_suspended = excluded.product_suspended,
                affected_orders = excluded.affected_orders,
                review_decision = excluded.review_decision,
                reviewer_name = excluded.reviewer_name,
                review_notes = excluded.review_notes,
                closed_at = excluded.closed_at
            """,
            (
                incident_id,
                1 if fields.get("product_suspended") else 0,
                json.dumps(fields.get("affected_orders") or []),
                fields.get("review_decision"),
                fields.get("reviewer_name"),
                fields.get("review_notes"),
                fields.get("closed_at"),
            ),
        )


def get_recall_record(incident_id: str) -> dict | None:
    """The recall record together with its incident's product details."""
    with connect() as conn:
        row = conn.execute(
            """
            SELECT r.*, i.product_name, i.producer_id, i.issue_type, i.issue_severity
            FROM recall_records r
            JOIN incidents i ON i.issue_id = r.incident_id
            WHERE r.incident_id = ?
            """,
            (incident_id,),
        ).fetchone()
    if row is None:
        return None
    record = dict(row)
    record["product_suspended"] = bool(record["product_suspended"])
    record["affected_orders"] = _json_list(record["affected_orders"])
    return record

