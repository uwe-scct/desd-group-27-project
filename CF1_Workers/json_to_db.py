"""
One-off import of the old JSON data stores into the SQLite database.

Run it once from the folder that holds the JSON files (or pass the folder):

    python migrate_json_to_db.py
    python migrate_json_to_db.py path/to/folder

Every file is optional and a missing one is skipped. The import is safe to run
again, because every row is written as an upsert. The one exception is orders.json:
it replaces the orders in the database, so the placeholder orders from the seed data
do not sit beside your real ones.

    orders.json                        -> orders, order_items
    product_catalogue.json             -> products (status)
    notification_records.json          -> notification_records
    recall_records.json                -> recall_records
    incident_archive.json / .jsonl     -> outcomes, incident_archive
    traceability_reports/*.json        -> traceability_reports

Set BRFN_DB_PATH to import into a database other than the default brfn.db.
"""

import json
import sys
from pathlib import Path

import db


def read_json(path: Path):
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def read_json_lines(path: Path) -> list[dict]:
    """Read a file of one JSON object per line (or a single JSON list)."""
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        return []
    if text.startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def import_orders(path: Path) -> str:
    orders = read_json(path)
    with db.connect() as conn:
        conn.execute("DELETE FROM order_items")
        conn.execute("DELETE FROM orders")
        for order in orders:
            conn.execute(
                "INSERT INTO orders (order_id, customer_id, contact_email) VALUES (?, ?, ?)",
                (order["orderId"], order["customerId"], order.get("contactEmail")),
            )
            for item in order["items"]:
                conn.execute(
                    "INSERT OR IGNORE INTO order_items (order_id, product_name, producer_id) VALUES (?, ?, ?)",
                    (order["orderId"], item["productName"], item["producerId"]),
                )
        known = {r["id"].casefold() for r in conn.execute("SELECT id FROM producers")}
        used = {item["producerId"] for order in orders for item in order["items"]}
    message = f"{len(orders)} order(s)"
    unknown = sorted(p for p in used if p.casefold() not in known)
    if unknown:
        message += (
            f"\n    WARNING: producer id(s) {unknown} are not in the producers table, so CF1 "
            "cannot identify them. Add them to SEED_PRODUCERS in db.py (and to SEED_PRODUCTS)."
        )
    return message


def import_catalogue(path: Path) -> str:
    entries = read_json(path)
    imported = 0
    for entry in entries:
        if entry.get("status") != "suspended":
            continue
        db.suspend_product(
            entry["productName"],
            entry["producerId"],
            entry.get("suspendedBy"),
            entry.get("suspendedAt"),
        )
        imported += 1
    return f"{imported} suspended product(s) of {len(entries)} entries"


def import_notifications(path: Path) -> str:
    records = read_json(path)
    db.save_notification_records(
        [
            {
                "incident_id": r["incidentId"],
                "stakeholder": r["stakeholder"],
                "stakeholder_id": r.get("id"),
                "outcome": r.get("outcome"),
                "recorded_at": r.get("recordedAt", ""),
            }
            for r in records
        ]
    )
    return f"{len(records)} record(s)"


def import_recalls(path: Path) -> str:
    records = read_json(path)
    for incident_id, r in records.items():
        db.save_recall_record(
            incident_id,
            {
                "product_name": r.get("productName"),
                "producer_id": r.get("producerId"),
                "issue_type": r.get("issueType"),
                "severity": r.get("severity"),
                "product_suspended": r.get("productSuspended", False),
                "affected_customers": r.get("affectedCustomers", []),
                "affected_orders": r.get("affectedOrders", []),
                "notification_results": r.get("notificationResults", []),
                "producer_outcome": r.get("producerOutcome"),
                "review_decision": r.get("reviewDecision"),
                "reviewer_name": r.get("reviewerName"),
                "review_notes": r.get("reviewNotes"),
                "closed_at": r.get("closedAt"),
            },
        )
    return f"{len(records)} record(s)"


def import_archive(path: Path) -> str:
    outcomes = read_json_lines(path)
    for outcome in outcomes:
        db.save_outcome(outcome)
        db.save_archive(
            outcome["issue_id"],
            {"incident": db.get_incident(outcome["issue_id"]), "outcome": db.get_outcome(outcome["issue_id"])},
            archived_at=outcome["recorded_at"],
        )
    return f"{len(outcomes)} archived outcome(s)"


def import_reports(folder: Path) -> str:
    files = sorted(folder.glob("*.json"))
    for f in files:
        db.save_traceability_report(read_json(f))
    return f"{len(files)} report(s)"


def main() -> None:
    folder = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(".")
    db.init_db()
    print(f"Importing from {folder.resolve()} into {db.DB_PATH}")

    steps = [
        ("orders.json", folder / "orders.json", import_orders),
        ("product_catalogue.json", folder / "product_catalogue.json", import_catalogue),
        ("notification_records.json", folder / "notification_records.json", import_notifications),
        ("recall_records.json", folder / "recall_records.json", import_recalls),
        ("incident_archive.jsonl", folder / "incident_archive.jsonl", import_archive),
        ("incident_archive.json", folder / "incident_archive.json", import_archive),
        ("traceability_reports/", folder / "traceability_reports", import_reports),
    ]
    for label, path, importer in steps:
        if not path.exists():
            print(f"  skipped   {label} (not found)")
            continue
        print(f"  imported  {label}: {importer(path)}")


if __name__ == "__main__":
    main()