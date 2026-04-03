"""
Tanivi Solar - Realtime Data Ingestion (Production-Aligned)
============================================================
Connects to local MS SQL Server (ipower DB) and exports
inverter + weather data to BigQuery.

Matches the existing data-ingestion-service format:
  - IngestedTime (UTC) for deduplication in materialized views
  - DTWIN=0 for measured data
  - Inverter → device_data table
  - Weather  → weather_data table
  - Timestamps converted from IST → UTC
  - High-frequency data handled via Batch Load API (Free and robust for millions of rows)
  - Hourly bulk ingestion with exhaustive fetching (no records missed)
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
    'server': 'DESKTOP-KS8KH7J',
    'database': 'ipower',
}

# 2. BigQuery Setup
BQ_KEY_FILE = 'solex-onm-c8ace501a88a.json'
PROJECT_ID = 'solex-onm'
DATASET_ID = 'tanivi_test'  # Later: replace with org dbname from Firestore

# Two separate tables (matching production system)
DEVICE_TABLE_ID = 'device_data'
WEATHER_TABLE_ID = 'weather_data'
FULL_DEVICE_TABLE = f"{PROJECT_ID}.{DATASET_ID}.{DEVICE_TABLE_ID}"
FULL_WEATHER_TABLE = f"{PROJECT_ID}.{DATASET_ID}.{WEATHER_TABLE_ID}"

# 3. Plant Metadata
PLANT_ID = 'OA1WQwgsaNtiNIZZMo6J'

# 4. Device Mapping: SQL Server Table Name -> BigQuery DeviceId (from Firestore)
DEVICE_MAP = {
    'INVERTER1': '7Op6uwRGfS9r902Ejko3',
    'INVERTER2': '9Cx5ygW5e372lRhPW8Nm',
    'INVERTER3': 'x1oB84LlOjVqRXfU9ZiG',
}

# 5. Weather table config
WEATHER_TABLE = 'WMS'
WEATHER_DEVICE_ID = 'dMmzSjvL8hUKEIQEb5SR'

# 6. Timezone offset: IST = UTC + 5:30
IST_OFFSET = datetime.timedelta(hours=5, minutes=30)

# 7. Realtime Settings
FETCH_INTERVAL_SECONDS = 3600  # Pull and push every 1 hour
BATCH_SIZE = 50000  # SQL fetch chunk size (to manage memory)
STATE_FILE = "sync_state.json"


# ==========================================
# BIGQUERY TABLE CREATION
# ==========================================

def create_bigquery_tables():
    """Create both device_data and weather_data tables with proper schemas."""
    print("Setting up BigQuery tables...")

    credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
    bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

    # Create dataset if it doesn't exist
    dataset_ref = bq_client.dataset(DATASET_ID)
    try:
        bq_client.create_dataset(dataset_ref)
        print(f"  Dataset {DATASET_ID} created.")
    except Exception as e:
        if "Already Exists" in str(e):
            print(f"  Dataset {DATASET_ID} already exists.")
        else:
            print(f"  Error creating dataset: {e}")
            return False

    # --- device_data schema ---
    device_schema = [
        bigquery.SchemaField("Timestamp", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("IngestedTime", "TIMESTAMP", mode="NULLABLE"),
        bigquery.SchemaField("PlantId", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("DeviceId", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("DTWIN", "INTEGER", mode="NULLABLE"),
        bigquery.SchemaField("PAC", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("PDC", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("POUT", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("PS", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("PQ", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("pf", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("IDC", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("IAC", "FLOAT", mode="REPEATED"),
        bigquery.SchemaField("VAC", "FLOAT", mode="REPEATED"),
    ]

    # --- weather_data schema ---
    weather_schema = [
        bigquery.SchemaField("Timestamp", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("IngestedTime", "TIMESTAMP", mode="NULLABLE"),
        bigquery.SchemaField("PlantId", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("DeviceId", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("DTWIN", "INTEGER", mode="NULLABLE"),
        bigquery.SchemaField("GHI", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("TAMB", "FLOAT", mode="NULLABLE"),
        bigquery.SchemaField("WSPD", "FLOAT", mode="NULLABLE"),
    ]

    # Create Tables
    for table_id, schema in [(DEVICE_TABLE_ID, device_schema), (WEATHER_TABLE_ID, weather_schema)]:
        table_ref = dataset_ref.table(table_id)
        try:
            bq_client.create_table(bigquery.Table(table_ref, schema=schema))
            print(f"  Table {table_id} created.")
        except Exception as e:
            if "Already Exists" in str(e):
                print(f"  Table {table_id} already exists.")
            else:
                print(f"  Error creating {table_id}: {e}")
                return False
    return True


# ==========================================
# DATA FETCHING (SQL SERVER)
# ==========================================

def get_ingested_time():
    return datetime.datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')


def ist_to_utc(ist_dt):
    """Convert IST datetime object to UTC ISO string."""
    if not ist_dt:
        return None
    utc_dt = ist_dt - IST_OFFSET
    return utc_dt.strftime('%Y-%m-%dT%H:%M:%SZ')


def get_last_sync(table_name: str) -> str:
    """Get last sync time for a specific table."""
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            state = json.load(f)
            ts = state.get(table_name, "2025-01-16 00:00:00")
            return str(ts).split(".")[0]
    return "2025-01-16 00:00:00"


def save_last_sync(table_name: str, ts: object) -> None:
    """Save last sync time."""
    state = {}
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            state = json.load(f)
    
    # Store as string
    state[table_name] = str(ts).split(".")[0]
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=4)


def fetch_inverter_data(cursor) -> list:
    """Fetch Inverter records from SQL Server (Exhaustive batch fetching)."""
    all_records = []
    ingested_time = get_ingested_time()

    for table_name, device_id in DEVICE_MAP.items():
        last_sync = get_last_sync(table_name)
        current_marker = last_sync
        
        while True:
            query = f"""
                SELECT TOP {BATCH_SIZE}
                    [TimeCol], [DEVICE], [ACT_PWR], [DC_PWR], [TOT_PWR_YLD],
                    [APT_PWR], [RCT_PWR], [PWR_FACT], [DC_CRNT],
                    [B_PHASE_CRNT], [R_PHASE_CRNT], [Y_PHASE_CRNT],
                    [BR_LINE_VOLT], [RY_LINE_VOLT], [YB_LINE_VOLT]
                FROM [{table_name}]
                WHERE [TimeCol] > ?
                ORDER BY [TimeCol] ASC
            """
            cursor.execute(query, (current_marker,))
            rows = cursor.fetchall()
            if not rows:
                break
            
            print(f"    [{table_name}] Fetched {len(rows)} records (Marker: {current_marker})...")
            for row in rows:
                record = {
                    "Timestamp": ist_to_utc(row[0]),
                    "IngestedTime": ingested_time,
                    "PlantId": PLANT_ID,
                    "DeviceId": device_id,
                    "DTWIN": 0,
                    "PAC": float(row[2]) if row[2] else 0.0,
                    "PDC": float(row[3]) if row[3] else 0.0,
                    "POUT": float(row[4]) if row[4] else 0.0,
                    "PS": float(row[5]) if row[5] else 0.0,
                    "PQ": float(row[6]) if row[6] else 0.0,
                    "pf": float(row[7]) if row[7] else 0.0,
                    "IDC": float(row[8]) if row[8] else 0.0,
                    "IAC": [float(row[9] or 0.0), float(row[10] or 0.0), float(row[11] or 0.0)],
                    "VAC": [float(row[12] or 0.0), float(row[13] or 0.0), float(row[14] or 0.0)],
                }
                all_records.append(record)
            
            current_marker = rows[-1][0]
            if len(rows) < BATCH_SIZE:
                break
        
        if all_records:
            save_last_sync(table_name, current_marker)

    return all_records


def fetch_weather_data(cursor) -> list:
    """Fetch Weather records from SQL Server (Exhaustive batch fetching)."""
    all_records = []
    ingested_time = get_ingested_time()
    last_sync = get_last_sync(WEATHER_TABLE)
    current_marker = last_sync

    while True:
        query = f"""
            SELECT TOP {BATCH_SIZE}
                [TimeCol], [WMS_GHI], [WMS_AIR_TEM], [WMS_WIND_SPEED]
            FROM [{WEATHER_TABLE}]
            WHERE [TimeCol] > ?
            ORDER BY [TimeCol] ASC
        """
        cursor.execute(query, (current_marker,))
        rows = cursor.fetchall()
        if not rows:
            break
        
        print(f"    [{WEATHER_TABLE}] Fetched {len(rows)} records (Marker: {current_marker})...")
        for row in rows:
            record = {
                "Timestamp": ist_to_utc(row[0]),
                "IngestedTime": ingested_time,
                "PlantId": PLANT_ID,
                "DeviceId": WEATHER_DEVICE_ID,
                "DTWIN": 0,
                "GHI": float(row[1]) if row[1] else 0.0,
                "TAMB": float(row[2]) if row[2] else 0.0,
                "WSPD": float(row[3]) if row[3] else 0.0,
            }
            all_records.append(record)
        
        current_marker = rows[-1][0]
        if len(rows) < BATCH_SIZE:
            break
            
    if all_records:
        save_last_sync(WEATHER_TABLE, current_marker)

    return all_records


# ==========================================
# BIGQUERY INGESTION
# ==========================================

def insert_to_bigquery(bq_client, table_id: str, records: list):
    """Insert records into BigQuery using Batch Load API."""
    if not records:
        return True

    table_ref = bq_client.dataset(DATASET_ID).table(table_id)
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )

    try:
        print(f"  Uploading {len(records)} records to {table_id}...")
        load_job = bq_client.load_table_from_json(records, table_ref, job_config=job_config)
        load_job.result()  # Wait for completion
        print(f"  Successfully loaded {len(records)} records.")
        return True
    except Exception as e:
        print(f"  BigQuery Load Error: {e}")
        return False


def verify_data(bq_client):
    """Verify data was inserted correctly."""
    print("\n" + "=" * 60)
    print("VERIFICATION")
    print("=" * 60)

    for table_id in [DEVICE_TABLE_ID, WEATHER_TABLE_ID]:
        try:
            full_path = f"{PROJECT_ID}.{DATASET_ID}.{table_id}"
            query = f"SELECT COUNT(*) as total FROM `{full_path}` WHERE PlantId = '{PLANT_ID}'"
            count = list(bq_client.query(query).result())[0].total
            print(f"  [{table_id}] Total records for plant: {count}")
        except Exception as e:
            print(f"  [{table_id}] Verification failed: {e}")


def get_odbc_connection():
    """Establish connection to local SQL Server."""
    connection_string = (
        "Driver={SQL Server};"
        f"Server={SQL_CONFIG['server']};"
        f"Database={SQL_CONFIG['database']};"
        "Trusted_Connection=yes;"
    )
    try:
        conn = pyodbc.connect(connection_string)
        return conn
    except Exception as e:
        print(f"SQL Server Connection Error: {e}")
        return None


# ==========================================
# ENTRY POINT
# ==========================================

if __name__ == "__main__":
    print("=" * 60)
    print("Tanivi Solar - Bulk Hourly Sync (Production-Aligned)")
    print("=" * 60)
    print(f"PlantId:    {PLANT_ID}")
    print(f"Interval:   {FETCH_INTERVAL_SECONDS/3600:.1f} hour(s)")
    print("=" * 60)

    if not os.path.exists(BQ_KEY_FILE):
        print(f"Error: {BQ_KEY_FILE} not found.")
        exit(1)

    # Initialize BigQuery
    credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
    bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

    if not create_bigquery_tables():
        exit(1)

    # Continuous realtime loop
    print(f"\nRunning in realtime mode (every {FETCH_INTERVAL_SECONDS} seconds)")
    print("Press Ctrl+C to stop.\n")

    while True:
        start_time = datetime.datetime.now()
        print(f"\n--- Cycle Start: {start_time.strftime('%Y-%m-%d %H:%M:%S')} ---")
        
        conn = get_odbc_connection()
        if conn:
            cursor = conn.cursor()
            
            # 1. Fetch ALL data since last sync (Exhaustive)
            inverter_records = fetch_inverter_data(cursor)
            weather_records = fetch_weather_data(cursor)
            conn.close()

            # 2. Upload in Bulk
            if inverter_records:
                insert_to_bigquery(bq_client, DEVICE_TABLE_ID, inverter_records)
            
            if weather_records:
                insert_to_bigquery(bq_client, WEATHER_TABLE_ID, weather_records)

            if not inverter_records and not weather_records:
                print("  No new data found.")

            # 3. Verify
            verify_data(bq_client)
        
        # 4. Sleep until next hour
        elapsed = (datetime.datetime.now() - start_time).total_seconds()
        wait_time = max(1, FETCH_INTERVAL_SECONDS - elapsed)
        print(f"\n--- Cycle Complete. Waiting {wait_time/60:.1f} minutes... ---")
        time.sleep(wait_time)
#okay