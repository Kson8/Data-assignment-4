"""Assignment 4 - SQL (PostgreSQL) + NoSQL (MongoDB) with replication.

Create a program that uses a NoSQL and an SQL database.
Add the attached CSV file as data to your databases so that
  1/3 exists in the NoSQL database,
  1/3 exists in the SQL database and
  1/3 exists in both.
Implement a front where a user can search for all data that exists in the
databases and individually each database.
Allow the user to modify the data and implement a replication protocol.

How the data is split
---------------------
Every CSV row gets a record_id (1..N, the row number). The CSV has 45 exact
duplicate Transaction_IDs, so Transaction_ID cannot be the key.
    record_id % 3 == 1  ->  SQL only     (placement = 'sql')
    record_id % 3 == 2  ->  NoSQL only   (placement = 'nosql')
    record_id % 3 == 0  ->  both         (placement = 'both')

Replication protocol (for records whose placement is 'both')
------------------------------------------------------------
* Multi-master: a shared record can be changed in either database.
* Every copy carries a version number and a last_modified timestamp.
  Each write increases the version by 1.
* Outbox log: every write is recorded in a replication_log in the
  database that received the write (a table in PostgreSQL, a collection
  in MongoDB).
* Eager replication: right after the local write the change is pushed to
  the other database and the log entry is marked APPLIED.
  If the other database is unreachable (real error or simulated outage
  from the menu), the entry stays PENDING.
* Sync (menu): 1) replays all PENDING log entries, 2) runs an
  anti-entropy check that compares the versions of every shared record
  in both databases and copies the newer copy over the older one.
* Conflict rule: last writer wins. The higher version wins; if the versions
  are equal, the later last_modified wins. An incoming change that is
  older than the stored copy is skipped (status STALE).
"""

import csv
import datetime
import decimal
import os
import re

import psycopg
from psycopg.types.json import Jsonb
import pymongo


# ---------------------------------------------------------------- settings
CSV_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                        "Sales_transactions_2022_2025.csv")

PG_SETTINGS = dict(host="localhost", port="5432", dbname="assignment_4",
                   user="postgres", password="admin")
MONGO_URI = "mongodb://localhost:27017"
MONGO_DB_NAME = "assignment_4"

SQL, NOSQL = "sql", "nosql"
DB_LABEL = {SQL: "PostgreSQL", NOSQL: "MongoDB"}

# Used to simulate an outage of one database (for showing replication)
online = {SQL: True, NOSQL: True}

# Globals filled by connect()
postgres_db = None
pg_cursor = None
mongo_db = None
mongo_collection = None
mongo_log = None


# ---------------------------------------------------------------- fields
# (column name, PostgreSQL type, kind)  kind: text / int / num / date / time
FIELDS = [
    ("transaction_id", "TEXT", "text"),
    ("order_id", "TEXT", "text"),
    ("customer_id", "TEXT", "text"),
    ("customer_name", "TEXT", "text"),
    ("customer_age", "INTEGER", "int"),
    ("customer_gender", "TEXT", "text"),
    ("customer_segment", "TEXT", "text"),
    ("order_date", "DATE", "date"),
    ("order_time", "TIME", "time"),
    ("sales_channel", "TEXT", "text"),
    ("store_id", "TEXT", "text"),
    ("store_name", "TEXT", "text"),
    ("country", "TEXT", "text"),
    ("region", "TEXT", "text"),
    ("city", "TEXT", "text"),
    ("product_id", "TEXT", "text"),
    ("product_name", "TEXT", "text"),
    ("product_category", "TEXT", "text"),
    ("product_subcategory", "TEXT", "text"),
    ("quantity", "INTEGER", "int"),
    ("unit_price", "NUMERIC(12,2)", "num"),
    ("discount_percentage", "NUMERIC(6,2)", "num"),
    ("sales_amount", "NUMERIC(12,2)", "num"),
    ("cost_amount", "NUMERIC(12,2)", "num"),
    ("profit", "NUMERIC(12,2)", "num"),
    ("payment_method", "TEXT", "text"),
    ("order_status", "TEXT", "text"),
    ("shipping_method", "TEXT", "text"),
    ("delivery_days", "INTEGER", "int"),
    ("return_flag", "TEXT", "text"),
    ("return_reason", "TEXT", "text"),
    ("sales_representative", "TEXT", "text"),
    ("promotion_code", "TEXT", "text"),
    ("customer_rating", "NUMERIC(3,1)", "num"),
    ("inventory_level", "INTEGER", "int"),
    ("order_year", "INTEGER", "int"),
]
FIELD_KIND = {name: kind for name, _, kind in FIELDS}
DATA_COLS = [name for name, _, _ in FIELDS]
META_COLS = ["placement", "version", "last_modified"]
ALL_COLS = ["record_id"] + DATA_COLS + META_COLS
TEXT_COLS = [name for name, _, kind in FIELDS if kind == "text"]


class DatabaseOffline(Exception):
    pass


# ---------------------------------------------------------------- helpers
def now():
    return datetime.datetime.now().isoformat(timespec="seconds")


def other(db):
    return NOSQL if db == SQL else SQL


def require_online(db):
    if not online[db]:
        raise DatabaseOffline(f"{DB_LABEL[db]} is offline")


def convert(field, raw):
    """Turn a string (from CSV or keyboard) into the right Python type."""
    if raw is None:
        return None
    raw = str(raw).strip()
    if raw == "":
        return None
    kind = FIELD_KIND[field]
    if kind == "int":
        return int(float(raw))
    if kind == "num":
        return float(raw)
    if kind == "date":
        return datetime.date.fromisoformat(raw).isoformat()
    if kind == "time":
        return datetime.time.fromisoformat(raw).isoformat()
    return raw


def normalize(record):
    """Make records from both databases look the same (plain Python types)."""
    out = {}
    for key in ALL_COLS:
        value = record.get(key)
        if isinstance(value, decimal.Decimal):
            value = float(value)
        elif isinstance(value, (datetime.date, datetime.time)):
            value = value.isoformat()
        out[key] = value
    return out


def placement_for(record_id):
    return {1: SQL, 2: NOSQL, 0: "both"}[record_id % 3]


def lives_in(placement):
    return [SQL, NOSQL] if placement == "both" else [placement]


# ---------------------------------------------------------------- connections
def connect():
    global postgres_db, pg_cursor, mongo_db, mongo_collection, mongo_log

    # Create the PostgreSQL database if it does not exist yet
    admin_settings = dict(PG_SETTINGS, dbname="postgres")
    with psycopg.connect(**admin_settings, autocommit=True) as admin:
        exists = admin.execute("SELECT 1 FROM pg_database WHERE datname = %s",
                               (PG_SETTINGS["dbname"],)).fetchone()
        if not exists:
            admin.execute(f'CREATE DATABASE "{PG_SETTINGS["dbname"]}"')

    postgres_db = psycopg.connect(**PG_SETTINGS, autocommit=True)
    pg_cursor = postgres_db.cursor()

    mongo_connection = pymongo.MongoClient(MONGO_URI)
    mongo_db = mongo_connection[MONGO_DB_NAME]
    mongo_collection = mongo_db["transactions"]
    mongo_log = mongo_db["replication_log"]


def create_pg_tables():
    columns = ",\n    ".join(f"{name} {pg_type}" for name, pg_type, _ in FIELDS)
    pg_cursor.execute("DROP TABLE IF EXISTS transactions")
    pg_cursor.execute("DROP TABLE IF EXISTS replication_log")
    pg_cursor.execute(f"""
        CREATE TABLE transactions (
            record_id INTEGER PRIMARY KEY,
            {columns},
            placement TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1,
            last_modified TEXT NOT NULL
        )""")
    pg_cursor.execute("CREATE INDEX ON transactions (transaction_id)")
    pg_cursor.execute("""
        CREATE TABLE replication_log (
            id SERIAL PRIMARY KEY,
            record_id INTEGER NOT NULL,
            operation TEXT NOT NULL,
            source TEXT NOT NULL,
            target TEXT,
            version INTEGER,
            payload JSONB,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            applied_at TEXT
        )""")


# ---------------------------------------------------------------- initial load
def initialize_dbs():
    online[SQL] = online[NOSQL] = True
    print("Reading CSV ...")
    with open(CSV_FILE, mode="r", newline="", encoding="utf-8") as csvfile:
        rows = list(csv.DictReader(csvfile))

    timestamp = now()
    sql_rows, mongo_docs = [], []
    for record_id, row in enumerate(rows, start=1):
        record = {"record_id": record_id}
        for name in DATA_COLS:
            csv_name = next(k for k in row if k.lower() == name)
            record[name] = convert(name, row[csv_name])
        record["placement"] = placement_for(record_id)
        record["version"] = 1
        record["last_modified"] = timestamp

        if SQL in lives_in(record["placement"]):
            sql_rows.append([record[c] for c in ALL_COLS])
        if NOSQL in lives_in(record["placement"]):
            mongo_docs.append(dict(record, _id=record_id))

    print("Creating PostgreSQL tables and loading rows ...")
    create_pg_tables()
    with pg_cursor.copy(f"COPY transactions ({', '.join(ALL_COLS)}) FROM STDIN") as copy:
        for values in sql_rows:
            copy.write_row(values)

    print("Loading MongoDB documents ...")
    mongo_collection.drop()
    mongo_log.drop()
    mongo_collection.insert_many(mongo_docs)
    mongo_collection.create_index("transaction_id")
    mongo_collection.create_index("placement")
    mongo_log.create_index("status")

    total = len(rows)
    both = sum(1 for i in range(1, total + 1) if placement_for(i) == "both")
    print(f"\nDone. {total} CSV rows loaded:")
    print(f"  PostgreSQL only : {total - both - (len(mongo_docs) - both)}")
    print(f"  MongoDB only    : {len(mongo_docs) - both}")
    print(f"  Both            : {both}")
    print(f"  Rows in PostgreSQL = {len(sql_rows)}, documents in MongoDB = {len(mongo_docs)}")


# ---------------------------------------------------------------- low level read/write
def get_record(db, record_id):
    require_online(db)
    if db == SQL:
        pg_cursor.execute(f"SELECT {', '.join(ALL_COLS)} FROM transactions WHERE record_id = %s",
                          (record_id,))
        row = pg_cursor.fetchone()
        return normalize(dict(zip(ALL_COLS, row))) if row else None
    doc = mongo_collection.find_one({"_id": record_id})
    return normalize(doc) if doc else None


def write_record(db, record):
    """Insert or replace a whole record in one database."""
    require_online(db)
    if db == SQL:
        cols = ", ".join(ALL_COLS)
        marks = ", ".join(["%s"] * len(ALL_COLS))
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in ALL_COLS if c != "record_id")
        pg_cursor.execute(
            f"INSERT INTO transactions ({cols}) VALUES ({marks}) "
            f"ON CONFLICT (record_id) DO UPDATE SET {updates}",
            [record[c] for c in ALL_COLS])
    else:
        mongo_collection.replace_one({"_id": record["record_id"]},
                                     dict(record, _id=record["record_id"]), upsert=True)


def delete_record(db, record_id):
    require_online(db)
    if db == SQL:
        pg_cursor.execute("DELETE FROM transactions WHERE record_id = %s", (record_id,))
    else:
        mongo_collection.delete_one({"_id": record_id})


def next_record_id():
    highest = 0
    for db in (SQL, NOSQL):
        if not online[db]:
            continue
        if db == SQL:
            pg_cursor.execute("SELECT COALESCE(MAX(record_id), 0) FROM transactions")
            highest = max(highest, pg_cursor.fetchone()[0])
        else:
            doc = mongo_collection.find_one(sort=[("_id", -1)])
            highest = max(highest, doc["_id"] if doc else 0)
    return highest + 1


# ---------------------------------------------------------------- replication log (outbox)
def log_add(db, record_id, operation, target, version, payload, status):
    entry = dict(record_id=record_id, operation=operation, source=db, target=target,
                 version=version, payload=payload, status=status,
                 created_at=now(), applied_at=None)
    if db == SQL:
        pg_cursor.execute(
            "INSERT INTO replication_log (record_id, operation, source, target, version, "
            "payload, status, created_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",
            (record_id, operation, db, target, version,
             Jsonb(payload) if payload else None, status, entry["created_at"]))
        return pg_cursor.fetchone()[0]
    return mongo_log.insert_one(entry).inserted_id


def log_set_status(db, entry_id, status):
    if db == SQL:
        pg_cursor.execute("UPDATE replication_log SET status = %s, applied_at = %s WHERE id = %s",
                          (status, now(), entry_id))
    else:
        mongo_log.update_one({"_id": entry_id},
                             {"$set": {"status": status, "applied_at": now()}})


def log_pending(db):
    if db == SQL:
        pg_cursor.execute("SELECT id, record_id, operation, version, payload FROM replication_log "
                          "WHERE status = 'PENDING' ORDER BY id")
        return [dict(id=r[0], record_id=r[1], operation=r[2], version=r[3], payload=r[4])
                for r in pg_cursor.fetchall()]
    return [dict(id=e["_id"], record_id=e["record_id"], operation=e["operation"],
                 version=e["version"], payload=e["payload"])
            for e in mongo_log.find({"status": "PENDING"}).sort("created_at", 1)]


def is_newer(a, b):
    """True if record a should win over record b (last writer wins)."""
    return (a["version"], a["last_modified"]) > (b["version"], b["last_modified"])


def apply_to_replica(target, operation, record_id, payload):
    """Apply one replicated change to the target database.
    Returns APPLIED or STALE (when the target already has a newer copy)."""
    require_online(target)
    if operation == "DELETE":
        delete_record(target, record_id)
        return "APPLIED"
    current = get_record(target, record_id)
    if current and not is_newer(payload, current):
        return "STALE"
    write_record(target, payload)
    return "APPLIED"


def replicate(source, operation, record):
    """Write log entry in the source database and push the change to the replica."""
    record_id = record["record_id"]
    if record["placement"] != "both":
        log_add(source, record_id, operation, None, record.get("version"), None, "LOCAL ONLY")
        print(f"  Record {record_id} only lives in {DB_LABEL[source]} - nothing to replicate.")
        return

    target = other(source)
    payload = None if operation == "DELETE" else record
    entry_id = log_add(source, record_id, operation, target, record.get("version"),
                       payload, "PENDING")
    try:
        status = apply_to_replica(target, operation, record_id, payload)
        log_set_status(source, entry_id, status)
        print(f"  Replicated {operation} of record {record_id}: "
              f"{DB_LABEL[source]} -> {DB_LABEL[target]} ({status})")
    except Exception as error:
        print(f"  Could not reach {DB_LABEL[target]} ({error}).")
        print("  The change is saved as PENDING in the replication log "
              "and will be sent on the next sync.")


def run_sync():
    print("\n--- Replication sync ---")
    # Step 1: replay pending outbox entries
    replayed = 0
    for source in (SQL, NOSQL):
        if not online[source]:
            print(f"  {DB_LABEL[source]} is offline - its log cannot be read now.")
            continue
        target = other(source)
        for entry in log_pending(source):
            try:
                status = apply_to_replica(target, entry["operation"],
                                          entry["record_id"], entry["payload"])
            except DatabaseOffline:
                print(f"  {DB_LABEL[target]} still offline - "
                      f"pending changes from {DB_LABEL[source]} stay queued.")
                break
            log_set_status(source, entry["id"], status)
            replayed += 1
            print(f"  Replayed {entry['operation']} of record {entry['record_id']} "
                  f"{DB_LABEL[source]} -> {DB_LABEL[target]} ({status})")
    print(f"  Pending log entries replayed: {replayed}")

    # Step 2: anti-entropy check of all shared records
    if not (online[SQL] and online[NOSQL]):
        print("  Anti-entropy check skipped (both databases must be online).")
        return
    pg_cursor.execute(f"SELECT {', '.join(ALL_COLS)} FROM transactions WHERE placement = 'both'")
    sql_copies = {r[0]: normalize(dict(zip(ALL_COLS, r))) for r in pg_cursor.fetchall()}
    mongo_copies = {d["_id"]: normalize(d) for d in mongo_collection.find({"placement": "both"})}

    fixed = 0
    for record_id in sorted(set(sql_copies) | set(mongo_copies)):
        a, b = sql_copies.get(record_id), mongo_copies.get(record_id)
        if a and b and a == b:
            continue
        if a and (not b or is_newer(a, b)):
            write_record(NOSQL, a)
            print(f"  Record {record_id}: PostgreSQL v{a['version']} -> MongoDB")
            fixed += 1
        elif b and (not a or is_newer(b, a)):
            write_record(SQL, b)
            print(f"  Record {record_id}: MongoDB v{b['version']} -> PostgreSQL")
            fixed += 1
    print(f"  Shared records checked: {len(set(sql_copies) | set(mongo_copies))}, "
          f"repaired: {fixed}")
    print("  Both databases are in sync.")


# ---------------------------------------------------------------- search
OPERATORS = {">=": "$gte", "<=": "$lte", "!=": "$ne", ">": "$gt", "<": "$lt", "=": "$eq"}


def parse_condition(field, text):
    """Returns (operator, value). Text fields default to 'contains'."""
    for op in OPERATORS:
        if text.startswith(op):
            return op, convert(field, text[len(op):])
    if FIELD_KIND[field] == "text":
        return "contains", text
    if FIELD_KIND[field] in ("date", "time"):
        return "contains", text          # e.g. 2024-11 finds November 2024
    return "=", convert(field, text)


def search_db(db, field, text):
    """field = None -> keyword search over all text fields; text = '' -> everything."""
    require_online(db)
    if db == SQL:
        where, params = "TRUE", []
        if text and field is None:
            where = " OR ".join(f"{c} ILIKE %s" for c in TEXT_COLS)
            params = [f"%{text}%"] * len(TEXT_COLS)
        elif text:
            op, value = parse_condition(field, text)
            if op == "contains":
                where, params = f"{field}::text ILIKE %s", [f"%{value}%"]
            else:
                where, params = f"{field} {'<>' if op == '!=' else op} %s", [value]
        pg_cursor.execute(f"SELECT {', '.join(ALL_COLS)} FROM transactions "
                          f"WHERE {where} ORDER BY record_id", params)
        return [normalize(dict(zip(ALL_COLS, r))) for r in pg_cursor.fetchall()]

    query = {}
    if text and field is None:
        pattern = {"$regex": re.escape(text), "$options": "i"}
        query = {"$or": [{c: pattern} for c in TEXT_COLS]}
    elif text:
        op, value = parse_condition(field, text)
        if op == "contains":
            query = {field: {"$regex": re.escape(str(value)), "$options": "i"}}
        else:
            query = {field: {OPERATORS[op]: value}}
    return [normalize(d) for d in mongo_collection.find(query).sort("_id", 1)]


def search(where, field, text):
    """where: sql / nosql / all. Returns list of (location, record)."""
    if where in (SQL, NOSQL):
        return [(DB_LABEL[where], r) for r in search_db(where, field, text)]

    merged = {}
    for db in (SQL, NOSQL):
        try:
            for r in search_db(db, field, text):
                merged.setdefault(r["record_id"], {})[db] = r
        except DatabaseOffline:
            print(f"  ({DB_LABEL[db]} is offline - showing results from the other database)")
    results = []
    for record_id in sorted(merged):
        copies = merged[record_id]
        if len(copies) == 2:
            a, b = copies[SQL], copies[NOSQL]
            location = "Both" if a == b else "Both (OUT OF SYNC)"
            results.append((location, a if is_newer(a, b) or a == b else b))
        else:
            db = next(iter(copies))
            results.append((DB_LABEL[db], copies[db]))
    return results


def print_results(results, limit=20):
    if not results:
        print("No records found.")
        return
    print(f"\n{len(results)} record(s) found" +
          (f" - showing first {limit}" if len(results) > limit else ""))
    header = (f"{'Rec':>6} {'Location':<19} {'Transaction':<10} {'Date':<10} "
              f"{'Customer':<18} {'Product':<22} {'Qty':>3} {'Sales':>9} {'Ver':>3}")
    print(header)
    print("-" * len(header))
    for location, r in results[:limit]:
        print(f"{r['record_id']:>6} {location:<19} {str(r['transaction_id']):<10} "
              f"{str(r['order_date']):<10} {str(r['customer_name'])[:18]:<18} "
              f"{str(r['product_name'])[:22]:<22} {str(r['quantity']):>3} "
              f"{str(r['sales_amount']):>9} {r['version']:>3}")


def show_record(record_id):
    copies = {}
    for db in (SQL, NOSQL):
        try:
            copy = get_record(db, record_id)
            if copy:
                copies[db] = copy
        except DatabaseOffline:
            print(f"  ({DB_LABEL[db]} is offline)")
    if not copies:
        print(f"Record {record_id} not found.")
        return None
    dbs = list(copies)
    print(f"\nRecord {record_id}")
    print(f"{'Field':<22}" + "".join(f"{DB_LABEL[d]:<28}" for d in dbs))
    print("-" * (22 + 28 * len(dbs)))
    for col in ALL_COLS:
        values = [str(copies[d][col]) for d in dbs]
        mark = "   <-- differs" if len(set(values)) > 1 else ""
        print(f"{col:<22}" + "".join(f"{v[:27]:<28}" for v in values) + mark)
    return copies


# ---------------------------------------------------------------- user input
def ask(prompt):
    return input(prompt).strip()


def ask_int(prompt):
    while True:
        text = ask(prompt)
        if text == "":
            return None
        if text.isdigit():
            return int(text)
        print("Please enter a number.")


def ask_field(allow_keyword=True):
    print("Fields: " + ", ".join(DATA_COLS))
    while True:
        prompt = "Field to search (Enter = keyword in all text fields): " if allow_keyword \
            else "Field: "
        field = ask(prompt).lower()
        if field == "" and allow_keyword:
            return None
        if field in FIELD_KIND:
            return field
        print("Unknown field.")


def choose_db(prompt, options):
    labels = {SQL: "PostgreSQL (SQL)", NOSQL: "MongoDB (NoSQL)", "all": "All databases"}
    for i, option in enumerate(options, start=1):
        print(f"  {i}) {labels[option]}")
    choice = ask(prompt)
    if choice.isdigit() and 1 <= int(choice) <= len(options):
        return options[int(choice) - 1]
    print("Not a valid option.")
    return None


# ---------------------------------------------------------------- menu actions
def search_menu():
    print("\nSearch in:")
    where = choose_db("Choose: ", ["all", SQL, NOSQL])
    if not where:
        return
    field = ask_field()
    hint = "(text: part of the word; numbers/dates: 5, >100, <=2023-01-01; Enter = all)"
    text = ask(f"Search value {hint}: ")
    try:
        results = search(where, field, text)
    except DatabaseOffline as error:
        print(error)
        return
    except (ValueError, psycopg.Error) as error:
        print(f"Invalid search value: {error}")
        return
    print_results(results)
    record_id = ask_int("Enter a record id to see the full record (Enter to skip): ")
    if record_id:
        show_record(record_id)


def update_menu():
    record_id = ask_int("Record id to modify: ")
    if not record_id:
        return
    copies = show_record(record_id)
    if not copies:
        return
    placement = next(iter(copies.values()))["placement"]
    if placement == "both":
        print("\nThis record exists in both databases. Which one do you write to?")
        source = choose_db("Choose: ", [SQL, NOSQL])
        if not source:
            return
    else:
        source = placement

    field = ask_field(allow_keyword=False)
    try:
        value = convert(field, ask(f"New value for {field} (Enter = empty): "))
    except ValueError as error:
        print(f"Invalid value: {error}")
        return

    try:
        record = get_record(source, record_id)
    except DatabaseOffline as error:
        print(error)
        return
    if record is None:
        print(f"Record {record_id} is not in {DB_LABEL[source]} (yet). Run a sync first.")
        return
    record[field] = value
    record["version"] += 1
    record["last_modified"] = now()
    write_record(source, record)
    print(f"  Updated {field} of record {record_id} in {DB_LABEL[source]} "
          f"(now version {record['version']}).")
    replicate(source, "UPDATE", record)


def insert_menu():
    print("\nWhere should the new record live?")
    print("  1) PostgreSQL only\n  2) MongoDB only\n  3) Both")
    placement = {"1": SQL, "2": NOSQL, "3": "both"}.get(ask("Choose: "))
    if not placement:
        print("Not a valid option.")
        return
    record = {c: None for c in ALL_COLS}
    print("Fill in the fields (Enter = leave empty):")
    for field in ["transaction_id", "order_id", "customer_name", "order_date",
                  "product_name", "product_category", "quantity", "unit_price",
                  "sales_amount", "city", "country"]:
        while True:
            try:
                record[field] = convert(field, ask(f"  {field}: "))
                break
            except ValueError:
                print("  Wrong format, try again.")
    if record["order_date"]:
        record["order_year"] = int(record["order_date"][:4])
    record.update(record_id=next_record_id(), placement=placement, version=1,
                  last_modified=now())
    source = SQL if placement in (SQL, "both") else NOSQL
    try:
        write_record(source, record)
    except DatabaseOffline as error:
        print(error)
        return
    print(f"  Inserted record {record['record_id']} into {DB_LABEL[source]}.")
    replicate(source, "INSERT", record)


def delete_menu():
    record_id = ask_int("Record id to delete: ")
    if not record_id:
        return
    copies = show_record(record_id)
    if not copies:
        return
    record = next(iter(copies.values()))
    source = next(iter(copies))
    if ask("Delete this record? (y/n): ").lower() != "y":
        return
    try:
        delete_record(source, record_id)
    except DatabaseOffline as error:
        print(error)
        return
    print(f"  Deleted record {record_id} from {DB_LABEL[source]}.")
    replicate(source, "DELETE", record)


def status_menu():
    print("\n--- Replication status ---")
    for db in (SQL, NOSQL):
        state = "ONLINE" if online[db] else "OFFLINE (simulated)"
        if not online[db]:
            print(f"{DB_LABEL[db]:<11}: {state}")
            continue
        if db == SQL:
            pg_cursor.execute("SELECT placement, COUNT(*) FROM transactions GROUP BY placement")
            counts = dict(pg_cursor.fetchall())
            pg_cursor.execute("SELECT COUNT(*) FROM replication_log WHERE status = 'PENDING'")
            pending = pg_cursor.fetchone()[0]
        else:
            counts = {d["_id"]: d["n"] for d in mongo_collection.aggregate(
                [{"$group": {"_id": "$placement", "n": {"$sum": 1}}}])}
            pending = mongo_log.count_documents({"status": "PENDING"})
        print(f"{DB_LABEL[db]:<11}: {state} | own records: {counts.get(db, 0)}, "
              f"shared records: {counts.get('both', 0)}, total: {sum(counts.values())}, "
              f"pending outgoing changes: {pending}")


def log_menu():
    print("\n--- Last replication log entries ---")
    entries = []
    if online[SQL]:
        pg_cursor.execute("SELECT id, record_id, operation, source, target, version, status, "
                          "created_at FROM replication_log ORDER BY id DESC LIMIT 15")
        entries += [dict(zip(["id", "record_id", "operation", "source", "target", "version",
                              "status", "created_at"], r)) for r in pg_cursor.fetchall()]
    if online[NOSQL]:
        entries += list(mongo_log.find().sort("created_at", -1).limit(15))
    entries.sort(key=lambda e: e["created_at"], reverse=True)
    if not entries:
        print("No entries yet.")
    for e in entries[:15]:
        target = DB_LABEL.get(e["target"], "-")
        print(f"{e['created_at']}  {e['operation']:<6} record {e['record_id']:<6} "
              f"{DB_LABEL[e['source']]:<10} -> {target:<10} v{e['version']}  {e['status']}")


def toggle_menu(db):
    online[db] = not online[db]
    print(f"{DB_LABEL[db]} is now {'ONLINE' if online[db] else 'OFFLINE (simulated outage)'}.")
    if online[db]:
        print("Tip: choose 'Run replication sync' to send the queued changes.")


def main_menu():
    print("")
    print("========== Sales database (PostgreSQL + MongoDB) ==========")
    print(f"  PostgreSQL: {'online' if online[SQL] else 'OFFLINE'}   "
          f"MongoDB: {'online' if online[NOSQL] else 'OFFLINE'}")
    print("1) Search data (all / PostgreSQL / MongoDB)")
    print("2) View one record (all copies)")
    print("3) Update a record")
    print("4) Insert a new record")
    print("5) Delete a record")
    print("6) Replication status")
    print("7) Run replication sync")
    print("8) Show replication log")
    print("9) Simulate PostgreSQL outage on/off")
    print("10) Simulate MongoDB outage on/off")
    print("11) Reset databases and load the CSV again")
    print("0) Quit")


def main():
    connect()
    pg_cursor.execute("SELECT to_regclass('transactions')")
    if pg_cursor.fetchone()[0] is None or mongo_collection.estimated_document_count() == 0:
        initialize_dbs()

    actions = {
        "1": search_menu,
        "2": lambda: show_record(ask_int("Record id: ") or 0),
        "3": update_menu,
        "4": insert_menu,
        "5": delete_menu,
        "6": status_menu,
        "7": run_sync,
        "8": log_menu,
        "9": lambda: toggle_menu(SQL),
        "10": lambda: toggle_menu(NOSQL),
        "11": initialize_dbs,
    }
    while True:
        main_menu()
        menu_select = ask("What would you like to do? ")
        if menu_select == "0":
            break
        action = actions.get(menu_select)
        if action:
            action()
        else:
            print("Not a valid option.")
    postgres_db.close()


if __name__ == "__main__":
    main()
