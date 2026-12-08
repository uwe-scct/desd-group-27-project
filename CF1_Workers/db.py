"""
Shared SQLite database for the CF1 and CF2 workers.

One file (brfn.db, next to this module unless BRFN_DB_PATH is set) holds the
reference data (producers, products, orders) and every store that used to be a
JSON file or an in-memory dict:

    CF1: incidents, outcomes, incident_archive, traceability_reports
    CF2: products (catalogue status), notification_records, recall_records

Both worker files import this module, so they must run on the same machine and
see the same database file. SQLite is in the Python standard library, so there
is nothing to install. Every write is an upsert keyed on the incident (or the
order, product and so on), so a Camunda job that is retried does not create
duplicate rows.

The functions are plain blocking calls. Each one opens its own short-lived
connection and finishes in well under a millisecond on a local disk, which is
fine for the handful of jobs these workers run at once.
"""

import json
import os
import sqlite3
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

DB_PATH = Path(os.environ.get("BRFN_DB_PATH", Path(__file__).with_name("brfn.db")))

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

CREATE TABLE IF NOT EXISTS orders (
    order_id      TEXT PRIMARY KEY,
    customer_id   TEXT NOT NULL,
    contact_email TEXT
);

CREATE TABLE IF NOT EXISTS order_items (
    order_id     TEXT NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    product_name TEXT NOT NULL,
    producer_id  TEXT NOT NULL,
    PRIMARY KEY (order_id, product_name, producer_id)
);
CREATE INDEX IF NOT EXISTS idx_order_items_product
    ON order_items (product_name COLLATE NOCASE, producer_id COLLATE NOCASE);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders (customer_id);

-- CF1: one row per reported incident (was the in-memory "issues" dict).
CREATE TABLE IF NOT EXISTS incidents (
    issue_id               TEXT PRIMARY KEY,
    product_name           TEXT,
    issue_description      TEXT,
    order_number           TEXT,
    customer_contact_email TEXT,
    issue_type             TEXT,
    issue_severity         TEXT,
    incident_status        TEXT,
    raised_at              TEXT,
    created_at             TEXT NOT NULL
);

-- CF1: why an incident ended without a recall (was the in-memory "outcomes" dict).
CREATE TABLE IF NOT EXISTS outcomes (
    issue_id     TEXT PRIMARY KEY,
    outcome_type TEXT NOT NULL,
    reason       TEXT NOT NULL,
    recorded_at  TEXT NOT NULL,
    order_number TEXT,
    product_name TEXT,
    missing      TEXT NOT NULL DEFAULT '[]'
);

-- CF1: frozen copy of the incident and its outcome (was incident_archive.json).
CREATE TABLE IF NOT EXISTS incident_archive (
    issue_id    TEXT PRIMARY KEY,
    archived_at TEXT NOT NULL,
    snapshot    TEXT NOT NULL
);

-- CF1: one report per genuine-risk incident (was traceability_reports/*.json).
CREATE TABLE IF NOT EXISTS traceability_reports (
    report_id    TEXT PRIMARY KEY,
    issue_id     TEXT NOT NULL UNIQUE,
    generated_at TEXT NOT NULL,
    product_id   TEXT,
    producer_id  TEXT,
    report       TEXT NOT NULL
);

-- CF2: one row per stakeholder per incident (was notification_records.json).
CREATE TABLE IF NOT EXISTS notification_records (
    incident_id    TEXT NOT NULL,
    stakeholder    TEXT NOT NULL,
    stakeholder_id TEXT NOT NULL DEFAULT '',
    outcome        TEXT,
    recorded_at    TEXT NOT NULL,
    PRIMARY KEY (incident_id, stakeholder, stakeholder_id)
);

-- CF2: one row per incident (was recall_records.json).
CREATE TABLE IF NOT EXISTS recall_records (
    incident_id          TEXT PRIMARY KEY,
    product_name         TEXT,
    producer_id          TEXT,
    issue_type           TEXT,
    severity             TEXT,
    product_suspended    INTEGER NOT NULL DEFAULT 0,
    affected_customers   TEXT NOT NULL DEFAULT '[]',
    affected_orders      TEXT NOT NULL DEFAULT '[]',
    notification_results TEXT NOT NULL DEFAULT '[]',
    producer_outcome     TEXT,
    review_decision      TEXT,
    reviewer_name        TEXT,
    review_notes         TEXT,
    closed_at            TEXT
);
"""

# ---- Seed data ---------------------------------------------------------------
# Loaded only into empty tables. The producers, products and order numbers are the
# CF1 test data. The customers and emails are placeholders so that CF2 has someone
# to notify; replace them by importing your real orders (migrate_json_to_db.py).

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

# order_id, customer_id, contact_email, product name, producer id
SEED_ORDERS = [
    ("O1001", "C001", "customer1@example.com", "Pizza", "prod-001"),
    ("O1002", "C002", "customer2@example.com", "Apple", "prod-001"),
    ("O1003", "C003", "customer3@example.com", "Cake", "prod-001"),
    ("O1004", "C001", "customer1@example.com", "Pizza", "prod-001"),  # repeat customer
    ("O1005", "C004", "customer4@example.com", "Pizza", "prod-001"),
    ("O1006", "C005", None, "Pizza", "P001"),  # no email: exercises CF2's SEND_FAILED path
    ("O1007", "C006", "customer6@example.com", "Apple", "prod-001"),
]


# ---- Connection handling -----------------------------------------------------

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
        # WAL lets a second process read while this one writes.
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript(SCHEMA)

        if conn.execute("SELECT COUNT(*) FROM producers").fetchone()[0] == 0:
            conn.executemany("INSERT INTO producers (id, name, email) VALUES (?, ?, ?)", SEED_PRODUCERS)
        if conn.execute("SELECT COUNT(*) FROM products").fetchone()[0] == 0:
            conn.executemany("INSERT INTO products (id, name, producer_id) VALUES (?, ?, ?)", SEED_PRODUCTS)
        if conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0:
            for order_id, customer_id, email, product, producer in SEED_ORDERS:
                conn.execute(
                    "INSERT INTO orders (order_id, customer_id, contact_email) VALUES (?, ?, ?)",
                    (order_id, customer_id, email),
                )
                conn.execute(
                    "INSERT INTO order_items (order_id, product_name, producer_id) VALUES (?, ?, ?)",
                    (order_id, product, producer),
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


# ---- Reference data: producers, products, orders -----------------------------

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
            WHERE i.order_id = o.order_id
              AND i.product_name = ? COLLATE NOCASE
              AND i.producer_id = ? COLLATE NOCASE
        )
        ORDER BY o.rowid
        """,
        (product_name, producer_id),
    ).fetchall()


def order_ids_for_product(product_id: str) -> list[str]:
    """Order numbers that contain the product (CF1: the affected orders)."""
    with connect() as conn:
        product = conn.execute(
            "SELECT name, producer_id FROM products WHERE id = ?", (product_id,)
        ).fetchone()
        if product is None:
            return []
        rows = _orders_for(conn, product["name"], product["producer_id"])
    return [r["order_id"] for r in rows]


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
                "orders": [r["order_id"] for r in _orders_for(conn, p["name"], producer_id)],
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
    """The customer's contact email from their orders, if any order has one."""
    with connect() as conn:
        row = conn.execute(
            """
            SELECT contact_email FROM orders
            WHERE customer_id = ? AND contact_email IS NOT NULL AND contact_email != ''
            ORDER BY rowid LIMIT 1
            """,
            (customer_id,),
        ).fetchone()
    return row["contact_email"] if row else None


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


# ---- CF1: incidents, outcomes, archive, traceability reports -----------------

_INCIDENT_FIELDS = {
    "product_name",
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
    return dict(row) if row else None


def save_outcome(outcome: dict) -> None:
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO outcomes (issue_id, outcome_type, reason, recorded_at,
                                  order_number, product_name, missing)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (issue_id) DO UPDATE SET
                outcome_type = excluded.outcome_type,
                reason = excluded.reason,
                recorded_at = excluded.recorded_at,
                order_number = excluded.order_number,
                product_name = excluded.product_name,
                missing = excluded.missing
            """,
            (
                outcome["issue_id"],
                outcome["outcome_type"],
                outcome["reason"],
                outcome["recorded_at"],
                outcome.get("order_number"),
                outcome.get("product_name"),
                json.dumps(outcome.get("missing") or []),
            ),
        )


def get_outcome(issue_id: str) -> dict | None:
    with connect() as conn:
        row = conn.execute("SELECT * FROM outcomes WHERE issue_id = ?", (issue_id,)).fetchone()
    if row is None:
        return None
    outcome = dict(row)
    outcome["missing"] = _json_list(outcome["missing"])
    return outcome


def save_archive(issue_id: str, snapshot: dict, archived_at: str | None = None) -> str:
    """Store a frozen copy of the incident. Archiving twice keeps the latest copy."""
    archived_at = archived_at or _now()
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO incident_archive (issue_id, archived_at, snapshot)
            VALUES (?, ?, ?)
            ON CONFLICT (issue_id) DO UPDATE SET
                archived_at = excluded.archived_at,
                snapshot = excluded.snapshot
            """,
            (issue_id, archived_at, json.dumps(snapshot)),
        )
    return archived_at


def get_archive(issue_id: str) -> dict | None:
    with connect() as conn:
        row = conn.execute("SELECT * FROM incident_archive WHERE issue_id = ?", (issue_id,)).fetchone()
    if row is None:
        return None
    return {"issue_id": row["issue_id"], "archived_at": row["archived_at"], "snapshot": json.loads(row["snapshot"])}


def save_traceability_report(report: dict) -> None:
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO traceability_reports (report_id, issue_id, generated_at,
                                              product_id, producer_id, report)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (report_id) DO UPDATE SET
                generated_at = excluded.generated_at,
                product_id = excluded.product_id,
                producer_id = excluded.producer_id,
                report = excluded.report
            """,
            (
                report["report_id"],
                report["issue_id"],
                report["generated_at"],
                report.get("product_id"),
                report.get("producer_id"),
                json.dumps(report),
            ),
        )


def get_traceability_report(issue_id: str) -> dict | None:
    with connect() as conn:
        row = conn.execute(
            "SELECT report FROM traceability_reports WHERE issue_id = ?", (issue_id,)
        ).fetchone()
    return json.loads(row["report"]) if row else None


# ---- CF2: notification records and recall records ----------------------------

def save_notification_records(records: list[dict]) -> None:
    """Save one row per stakeholder. Running the same incident again replaces its rows."""
    with connect() as conn:
        conn.executemany(
            """
            INSERT INTO notification_records (incident_id, stakeholder, stakeholder_id, outcome, recorded_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (incident_id, stakeholder, stakeholder_id) DO UPDATE SET
                outcome = excluded.outcome,
                recorded_at = excluded.recorded_at
            """,
            [
                (
                    r["incident_id"],
                    r["stakeholder"],
                    r.get("stakeholder_id") or "",
                    r.get("outcome"),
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
    """Create or update the single recall record for an incident."""
    with connect() as conn:
        conn.execute(
            """
            INSERT INTO recall_records (incident_id, product_name, producer_id, issue_type, severity,
                                        product_suspended, affected_customers, affected_orders,
                                        notification_results, producer_outcome, review_decision,
                                        reviewer_name, review_notes, closed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (incident_id) DO UPDATE SET
                product_name = excluded.product_name,
                producer_id = excluded.producer_id,
                issue_type = excluded.issue_type,
                severity = excluded.severity,
                product_suspended = excluded.product_suspended,
                affected_customers = excluded.affected_customers,
                affected_orders = excluded.affected_orders,
                notification_results = excluded.notification_results,
                producer_outcome = excluded.producer_outcome,
                review_decision = excluded.review_decision,
                reviewer_name = excluded.reviewer_name,
                review_notes = excluded.review_notes,
                closed_at = excluded.closed_at
            """,
            (
                incident_id,
                fields.get("product_name"),
                fields.get("producer_id"),
                fields.get("issue_type"),
                fields.get("severity"),
                1 if fields.get("product_suspended") else 0,
                json.dumps(fields.get("affected_customers") or []),
                json.dumps(fields.get("affected_orders") or []),
                json.dumps(fields.get("notification_results") or []),
                fields.get("producer_outcome"),
                fields.get("review_decision"),
                fields.get("reviewer_name"),
                fields.get("review_notes"),
                fields.get("closed_at"),
            ),
        )


def get_recall_record(incident_id: str) -> dict | None:
    with connect() as conn:
        row = conn.execute("SELECT * FROM recall_records WHERE incident_id = ?", (incident_id,)).fetchone()
    if row is None:
        return None
    record = dict(row)
    record["product_suspended"] = bool(record["product_suspended"])
    for key in ("affected_customers", "affected_orders", "notification_results"):
        record[key] = _json_list(record[key])
    return record