import sqlite3
c = sqlite3.connect("brfn.db")
for t in ("producers", "products", "order_items"):
    col = "id" if t == "producers" else "producer_id"
    print(t, c.execute(f"SELECT DISTINCT {col} FROM {t}").fetchall())