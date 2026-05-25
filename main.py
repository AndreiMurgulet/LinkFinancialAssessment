import sqlite3
import polars as pl
import pandas as pd
import glob
import os
import time


DATA_FOLDER = "data"
OUTPUT_FOLDER = "output"
DB_NAME = "database.db"

os.makedirs(OUTPUT_FOLDER, exist_ok=True)
conn = sqlite3.connect(DB_NAME)
cursor = conn.cursor()


cursor.execute("""
CREATE TABLE IF NOT EXISTS accounts (
    id INTEGER PRIMARY KEY,
    name TEXT,
    address TEXT
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS daily_status (
    account INTEGER,
    queue TEXT,
    status TEXT,
    changed_datetime TEXT
)
""")

cursor.execute("""
CREATE TABLE IF NOT EXISTS monthly_status (
    account INTEGER,
    queue TEXT,
    status TEXT,
    month TEXT
)
""")

conn.commit()

print("Tables created")

accounts_path = os.path.join(DATA_FOLDER, "accounts.csv")
accounts_df = pl.read_csv(accounts_path)
accounts_df = accounts_df.rename({
    "account_id": "id"
})
print(f"Accounts loaded: {accounts_df.shape[0]} rows")

daily_files = glob.glob(
    os.path.join(DATA_FOLDER, "daily_*.csv")
)

if not daily_files:
    raise Exception("No daily files found")

print(f"Found {len(daily_files)} daily files")

daily_dfs = []

for file in daily_files:

    print(f"Loading daily file: {file}")

    df = pl.read_csv(
        file,
        schema_overrides={
            "account": pl.Int64,
            "queue": pl.Utf8,
            "status": pl.Utf8,
            "changed_datetime": pl.Utf8
        },
        infer_schema_length=10000
    )
    daily_dfs.append(df)


daily_df = pl.concat(daily_dfs)

print(f"Total daily rows: {daily_df.shape[0]}")

monthly_files = glob.glob(
    os.path.join(DATA_FOLDER, "monthly_*.csv")
)

if not monthly_files:
    raise Exception("No monthly files found")

print(f"Found {len(monthly_files)} monthly files")

monthly_dfs = []

for file in monthly_files:

    print(f"Loading monthly file: {file}")

    df = pl.read_csv(
        file,
        schema_overrides={
            "account": pl.Int64,
            "queue": pl.Utf8,
            "status": pl.Utf8,
            "changed_datetime": pl.Utf8
        },
        infer_schema_length=10000
    )

    monthly_dfs.append(df)

monthly_df = pl.concat(monthly_dfs)

print(f"Total monthly rows: {monthly_df.shape[0]}")

daily_df = daily_df.unique()
monthly_df = monthly_df.unique()
accounts_df = accounts_df.unique()

daily_df = daily_df.drop_nulls([
    "account",
    "changed_datetime"
])

monthly_df = monthly_df.drop_nulls([
    "account",
    "month"
])

accounts_df = accounts_df.drop_nulls([
    "id"
])


daily_df = daily_df.with_columns(
    pl.col("changed_datetime")
    .str.strptime(pl.Datetime, strict=False)
)



print("Date parsing completed")

accounts_df.to_pandas().to_sql(
    "accounts",
    conn,
    if_exists="replace",
    index=False
)

print("Accounts inserted into DB")


daily_df.to_pandas().to_sql(
    "daily_status",
    conn,
    if_exists="replace",
    index=False
)

print("Daily status inserted into DB")


monthly_df.to_pandas().to_sql(
    "monthly_status",
    conn,
    if_exists="replace",
    index=False
)

print("Monthly status inserted into DB")


query_activity = """
WITH latest_updates AS (

    SELECT
        account,
        queue,
        status,
        changed_datetime,

        ROW_NUMBER() OVER (
            PARTITION BY account
            ORDER BY changed_datetime DESC
        ) AS rn

    FROM daily_status

    WHERE changed_datetime >= '2025-01-01'
)

SELECT
    a.id AS account_id,
    a.name,
    a.address,
    l.changed_datetime AS latest_update_datetime,
    l.queue,
    l.status

FROM latest_updates l

JOIN accounts a
    ON a.id = l.account

WHERE l.rn = 1

ORDER BY latest_update_datetime DESC
"""

activity_df = pd.read_sql_query(query_activity, conn)

activity_output = os.path.join(
    OUTPUT_FOLDER,
    "accounts_activity.csv"
)

activity_df.to_csv(activity_output, index=False)

print("accounts_activity.csv generated")

query_collections_legal = """
WITH filtered AS (

    SELECT *

    FROM daily_status

    WHERE queue IN ('COLLECTIONS', 'LEGAL')
      AND changed_datetime <= '2025-11-27'
),

latest AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY account
            ORDER BY changed_datetime DESC
        ) AS rn

    FROM filtered
)

SELECT
    a.id AS account_id,
    a.name,
    a.address,
    l.queue,
    l.status,
    l.changed_datetime

FROM latest l

JOIN accounts a
    ON a.id = l.account

WHERE l.rn = 1

ORDER BY l.changed_datetime DESC
"""

recent_df = pd.read_sql_query(
    query_collections_legal,
    conn
)

recent_output = os.path.join(
    OUTPUT_FOLDER,
    "recent_collections_legal.csv"
)

recent_df.to_csv(recent_output, index=False)

print("recent_collections_legal.csv generated")

slow_query = """
SELECT
    a.id,
    a.name,
    d.queue,
    d.status,
    d.changed_datetime

FROM daily_status d

JOIN accounts a
    ON a.id = d.account

WHERE d.queue IN ('COLLECTIONS', 'LEGAL')
"""

start_time = time.time()

pd.read_sql_query(slow_query, conn)

before_time = time.time() - start_time

print(f"Before optimization: {before_time:.6f} sec")

cursor.execute("""
CREATE INDEX IF NOT EXISTS idx_daily_account
ON daily_status(account)
""")

cursor.execute("""
CREATE INDEX IF NOT EXISTS idx_daily_queue
ON daily_status(queue)
""")

cursor.execute("""
CREATE INDEX IF NOT EXISTS idx_daily_datetime
ON daily_status(changed_datetime)
""")


cursor.execute("""
CREATE INDEX IF NOT EXISTS idx_queue_datetime
ON daily_status(queue, changed_datetime)
""")

conn.commit()

print("Indexes created")

start_time = time.time()

pd.read_sql_query(slow_query, conn)

after_time = time.time() - start_time

print(f"After optimization: {after_time:.6f} sec")

if before_time > 0:
    improvement = (
        (before_time - after_time)
        / before_time
    ) * 100
else:
    improvement = 0

performance_path = os.path.join(
    OUTPUT_FOLDER,
    "performance_report.txt"
)

with open(performance_path, "w") as f:

    f.write("PERFORMANCE REPORT\n")
    f.write("========================\n\n")

    f.write(
        f"Execution BEFORE optimization: "
        f"{before_time:.6f} seconds\n"
    )

    f.write(
        f"Execution AFTER optimization: "
        f"{after_time:.6f} seconds\n"
    )

    f.write(
        f"Performance improvement: "
        f"{improvement:.2f}%\n\n"
    )

    f.write("Implemented optimizations:\n")
    f.write("- Added index on account\n")
    f.write("- Added index on queue\n")
    f.write("- Added index on changed_datetime\n")
    f.write("- Added composite index (queue, changed_datetime)\n")
    f.write("- Removed duplicates before DB load\n")
    f.write("- Parsed dates before loading\n")
    f.write("- Used ROW_NUMBER() for latest record selection\n")
    f.write("- Used SQL filtering instead of Python filtering\n")

print("performance_report.txt generated")


steps_path = os.path.join(
    OUTPUT_FOLDER,
    "solution_steps.txt"
)

with open(steps_path, "w") as f:

    f.write("TECHNICAL ASSESSMENT SOLUTION STEPS\n")
    f.write("=====================================\n\n")

    f.write("1. Created SQLite database and tables.\n")
    f.write("2. Loaded accounts CSV file.\n")
    f.write("3. Loaded all daily CSV files dynamically using glob.\n")
    f.write("4. Loaded all monthly CSV files dynamically using glob.\n")
    f.write("5. Combined all daily files into one DataFrame.\n")
    f.write("6. Combined all monthly files into one DataFrame.\n")
    f.write("7. Removed duplicate records.\n")
    f.write("8. Removed invalid/null records.\n")
    f.write("9. Parsed datetime and date columns.\n")
    f.write("10. Loaded cleaned data into SQLite tables.\n")
    f.write("11. Queried accounts with activity after 2025-01-01.\n")
    f.write("12. Joined activity data with accounts table.\n")
    f.write("13. Selected latest updates using ROW_NUMBER().\n")
    f.write("14. Retrieved latest COLLECTIONS/LEGAL records.\n")
    f.write("15. Measured query performance before optimization.\n")
    f.write("16. Added indexes for performance improvement.\n")
    f.write("17. Measured query performance after optimization.\n")
    f.write("18. Exported final CSV and TXT outputs.\n")

print("solution_steps.txt generated")

explain_query = """
EXPLAIN QUERY PLAN
SELECT
    a.id,
    a.name,
    d.queue,
    d.status
FROM daily_status d
JOIN accounts a
    ON a.id = d.account
WHERE d.queue IN ('COLLECTIONS', 'LEGAL')
"""

plan = cursor.execute(explain_query).fetchall()


conn.close()

print("\nALL TASKS COMPLETED SUCCESSFULLY")

