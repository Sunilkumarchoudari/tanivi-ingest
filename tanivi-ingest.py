"""
Tanivi Solar - Realtime Data Ingestion
=======================================
Follows same structure as data-ingestion-tanvi-test-simple.py
but connects to actual MS SQL Server instead of using dummy data.
"""

import json
import datetime
import os
import time
import pyodbc
from google.cloud import bigquery
from google.oauth2 import service_account

# ==========================================
# CONFIGURATION
# ==========================================

# 1. MS SQL Server Connection (Windows Authentication)
SQL_CONFIG = {
    'driver': '{ODBC Driver 17 for SQL Server}',
    'server': 'DESKTOP-KS8KH7J',
    'database': 'ipower',
}

# 2. BigQuery Setup
BQ_KEY_FILE = 'solex-onm-c8ace501a88a.json'
PROJECT_ID = 'solex-onm'
DATASET_ID = 'tanivi_test'
TABLE_ID = 'device_data'
FULL_TABLE_ID = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"

# Plant Metadata
PLANT_ID = 'tanivi_solar_plant'

# List of all device tables in the SQL Server
# Each table = one inverter device
DEVICE_TABLES = ['INVERTER1', 'INVERTER2', 'INVERTER3']
# Add more tables as needed: 'INVERTER4', 'INVERTER5', etc.

# Realtime Settings
SYNC_INTERVAL_SECONDS = 300  # 5 minutes

# State file to track progress (stores last sync per table)
STATE_FILE = "sync_state.json"


def create_bigquery_table():
    """Create BigQuery table with proper schema (same as test script)"""
    print("Creating BigQuery table...")

    credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
    bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

    # Create dataset if it doesn't exist
    dataset_ref = bq_client.dataset(DATASET_ID)
    try:
        bq_client.create_dataset(dataset_ref)
        print(f"Dataset {DATASET_ID} created.")
    except Exception as e:
        if "Already Exists" in str(e):
            print(f"Dataset {DATASET_ID} already exists.")
        else:
            print(f"Error creating dataset: {e}")
            return False

    # Define table schema (must match existing data_handler.py format)
    schema = [
        bigquery.SchemaField("Timestamp", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("PlantId", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("DeviceId", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("PAC", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("PDC", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("POUT", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("E_DAY", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("PS", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("PQ", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("pf", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("IDC", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("IAC", "FLOAT", mode="REPEATED"),
        bigquery.SchemaField("VAC", "FLOAT", mode="REPEATED"),
    ]

    table_ref = dataset_ref.table(TABLE_ID)
    table = bigquery.Table(table_ref, schema=schema)

    try:
        bq_client.create_table(table)
        print(f"Table {TABLE_ID} created successfully.")
        print("Waiting 30 seconds for BigQuery table to become ready...")
        time.sleep(30)
        return True
    except Exception as e:
        if "Already Exists" in str(e):
            print(f"Table {TABLE_ID} already exists.")
            return True
        else:
            print(f"Error creating table: {e}")
            return False


def get_last_sync(table_name):
    """Get last sync time for a specific table."""
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            state = json.load(f)
            ts = state.get(table_name, "2020-01-01 00:00:00")
            # Strip microseconds - basic SQL Server driver can't handle them
            return ts.split(".")[0]
    return "2020-01-01 00:00:00"


def save_last_sync(table_name: str, ts: object) -> None:
    """Save last sync time for a specific table."""
    state: dict[str, str] = {}
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            loaded = json.load(f)
            if isinstance(loaded, dict):
                state = {str(k): str(v) for k, v in loaded.items()}
    # Save without microseconds
    state[table_name] = str(ts).split(".")[0]
    with open(STATE_FILE, "w") as f:
        json.dump(state, f)


def fetch_from_sql_server():
    """
    Connect to local MS SQL Server and fetch new data from ALL inverter tables.
    Each table (INVERTER1, INVERTER2, etc.) = one device.
    Table name is used as DeviceId.
    """
    all_bq_rows = []

    # Auto-detect available SQL Server ODBC driver
    available_drivers = [d for d in pyodbc.drivers() if 'SQL Server' in d]
    if not available_drivers:
        print("ERROR: No SQL Server ODBC driver found! Install 'ODBC Driver 17 for SQL Server'.")
        print("Available drivers:", pyodbc.drivers())
        return []

    driver = available_drivers[0]  # Use first available
    print(f"Using ODBC driver: {driver}")

    conn_str = (
        f"DRIVER={{{driver}}};"
        f"SERVER={SQL_CONFIG['server']};"
        f"DATABASE={SQL_CONFIG['database']};"
        f"Trusted_Connection=yes;"
    )
    conn = pyodbc.connect(conn_str)
    cursor = conn.cursor()

    for table_name in DEVICE_TABLES:
        last_sync = get_last_sync(table_name)
        print(f"[{table_name}] Fetching records newer than {last_sync}...")

        try:
            query = f"""
                SELECT TOP 500
                    [TimeCol], [DEVICE], [ACT_PWR], [DC_PWR], [TOT_PWR_YLD],
                    [DAILY_ENG], [APT_PWR], [RCT_PWR], [PWR_FACT], [DC_CRNT],
                    [B_PHASE_CRNT], [R_PHASE_CRNT], [Y_PHASE_CRNT],
                    [BR_LINE_VOLT], [RY_LINE_VOLT], [YB_LINE_VOLT]
                FROM [{table_name}]
                WHERE [TimeCol] > ?
                ORDER BY [TimeCol] ASC
            """
            cursor.execute(query, (last_sync,))
            rows = cursor.fetchall()

            if not rows:
                print(f"[{table_name}] No new records.")
                continue

            print(f"[{table_name}] Found {len(rows)} new records.")

            # Map SQL Server columns -> BigQuery fields
            # SELECT order: 0=TimeCol, 1=DEVICE, 2=ACT_PWR, 3=DC_PWR, 4=TOT_PWR_YLD,
            #   5=DAILY_ENG, 6=APT_PWR, 7=RCT_PWR, 8=PWR_FACT, 9=DC_CRNT,
            #   10=B_PHASE_CRNT, 11=R_PHASE_CRNT, 12=Y_PHASE_CRNT,
            #   13=BR_LINE_VOLT, 14=RY_LINE_VOLT, 15=YB_LINE_VOLT
            for row in rows:
                record = {
                    "Timestamp": row[0].strftime('%Y-%m-%dT%H:%M:%SZ'),
                    "PlantId": PLANT_ID,
                    "DeviceId": table_name,  # INVERTER1, INVERTER2, etc.
                    "PAC": float(row[2]) if row[2] else 0.0,
                    "PDC": float(row[3]) if row[3] else 0.0,
                    "POUT": (float(row[4]) * 0.001) if row[4] else 0.0,
                    "E_DAY": (float(row[5]) * 0.001) if row[5] else 0.0,
                    "PS": float(row[6]) if row[6] else 0.0,
                    "PQ": float(row[7]) if row[7] else 0.0,
                    "pf": float(row[8]) if row[8] else 0.0,
                    "IDC": float(row[9]) if row[9] else 0.0,
                    "IAC": [
                        float(row[10]) if row[10] else 0.0,
                        float(row[11]) if row[11] else 0.0,
                        float(row[12]) if row[12] else 0.0,
                    ],
                    "VAC": [
                        float(row[13]) if row[13] else 0.0,
                        float(row[14]) if row[14] else 0.0,
                        float(row[15]) if row[15] else 0.0,
                    ],
                }
                all_bq_rows.append(record)

            # Save last sync for THIS table
            save_last_sync(table_name, rows[-1][0])

        except Exception as e:
            print(f"[{table_name}] Error: {e}")
            continue

    conn.close()
    return all_bq_rows


def sync_data():
    """Same flow as test script but with real SQL Server data."""

    # Create BigQuery table if needed
    if not create_bigquery_table():
        print("Failed to create BigQuery table. Exiting.")
        return

    # Auth with BigQuery
    credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
    bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

    # Fetch real data from ALL inverter tables
    bq_rows = fetch_from_sql_server()

    if not bq_rows:
        print("No new data from any table.")
        return

    # Insert data into BigQuery
    try:
        print(f"Inserting {len(bq_rows)} total records into BigQuery...")
        errors = bq_client.insert_rows_json(FULL_TABLE_ID, bq_rows)

        if not errors:
            print(f"Records inserted: {len(bq_rows)}")
        else:
            print(f"BigQuery Errors: {errors}")

    except Exception as e:
        print(f"BigQuery Insertion Error: {e}")


def verify_data():
    """Verify data was inserted correctly (same as test script)."""
    print("\nVerifying data in BigQuery...")

    try:
        credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
        bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

        query = f"""
            SELECT
                Timestamp, PlantId, DeviceId, PAC, PDC, E_DAY,
                ARRAY_LENGTH(IAC) as IAC_count,
                ARRAY_LENGTH(VAC) as VAC_count
            FROM `{FULL_TABLE_ID}`
            WHERE PlantId = '{PLANT_ID}'
            ORDER BY Timestamp DESC
            LIMIT 10
        """

        query_job = bq_client.query(query)
        results = query_job.result()

        print(f"Recent records in BigQuery:")
        print(f"{'Timestamp':<25} {'DeviceId':<10} {'PAC':<8} {'PDC':<8} {'E_DAY':<8} {'IAC':<5} {'VAC':<5}")
        print("-" * 75)

        for row in results:
            print(f"{row.Timestamp.strftime('%Y-%m-%d %H:%M'):<25} {row.DeviceId:<10} {row.PAC:<8.2f} {row.PDC:<8.2f} {row.E_DAY:<8.3f} {row.IAC_count:<5} {row.VAC_count:<5}")

        count_query = f"SELECT COUNT(*) as total FROM `{FULL_TABLE_ID}` WHERE PlantId = '{PLANT_ID}'"
        count_job = bq_client.query(count_query)
        total_count = list(count_job.result())[0].total

        print(f"\nTotal records for plant {PLANT_ID}: {total_count}")

    except Exception as e:
        print(f"Verification Error: {e}")


if __name__ == "__main__":
    print("Tanivi Solar - Realtime Data Sync")
    print("=" * 60)

    # Check if credentials file exists
    if not os.path.exists(BQ_KEY_FILE):
        print(f"BigQuery credentials file not found: {BQ_KEY_FILE}")
        print("Please ensure your service account JSON file is in the same directory.")
        exit(1)

    # Continuous realtime loop
    print(f"Running in realtime mode (every {SYNC_INTERVAL_SECONDS} seconds)")
    print("Press Ctrl+C to stop.\n")

    while True:
        try:
            sync_data()
            verify_data()
        except KeyboardInterrupt:
            print("\nStopped by user.")
            break
        except Exception as e:
            print(f"Error in sync cycle: {e}")

        print(f"\nWaiting {SYNC_INTERVAL_SECONDS} seconds for next cycle...\n")
        time.sleep(SYNC_INTERVAL_SECONDS)
#test