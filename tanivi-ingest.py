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
SYNC_INTERVAL_SECONDS = 300  # 5 minutes
BATCH_SIZE = 5000  # Records per table per cycle

# State file to track progress (stores last sync per table)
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

    tables_created = False

    # --- device_data schema (Inverter data) ---
    # Matches production: Timestamp, IngestedTime, PlantId, DeviceId, DTWIN + inverter fields
    device_schema = [
        bigquery.SchemaField("Timestamp", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("IngestedTime", "TIMESTAMP", mode="NULLABLE"),
        bigquery.SchemaField("PlantId", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("DeviceId", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("DTWIN", "INTEGER", mode="NULLABLE"),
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

    device_table_ref = dataset_ref.table(DEVICE_TABLE_ID)
    device_table = bigquery.Table(device_table_ref, schema=device_schema)

    try:
        bq_client.create_table(device_table)
        print(f"  Table {DEVICE_TABLE_ID} created.")
        tables_created = True
    except Exception as e:
        if "Already Exists" in str(e):
            print(f"  Table {DEVICE_TABLE_ID} already exists.")
        else:
            print(f"  Error creating {DEVICE_TABLE_ID}: {e}")
            return False

    # --- weather_data schema (Weather data) ---
    # Matches production: separate table for WeatherStation devices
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

    weather_table_ref = dataset_ref.table(WEATHER_TABLE_ID)
    weather_table = bigquery.Table(weather_table_ref, schema=weather_schema)

    try:
        bq_client.create_table(weather_table)
        print(f"  Table {WEATHER_TABLE_ID} created.")
        tables_created = True
    except Exception as e:
        if "Already Exists" in str(e):
            print(f"  Table {WEATHER_TABLE_ID} already exists.")
        else:
            print(f"  Error creating {WEATHER_TABLE_ID}: {e}")
            return False

    # Wait for new tables to be ready for streaming inserts
    if tables_created:
        print("  Waiting 30 seconds for new tables to become ready...")
        time.sleep(30)

    return True


# ==========================================
# SYNC STATE MANAGEMENT
# ==========================================

def get_last_sync(table_name: str) -> str:
    """Get last sync time for a specific table."""
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            state = json.load(f)
            ts = state.get(table_name, "2020-01-01 00:00:00")
            # Strip microseconds - basic SQL Server driver can't handle them
            return str(ts).split(".")[0]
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


def ist_to_utc(ist_timestamp: datetime.datetime) -> str:
    """Convert IST timestamp from SQL Server to UTC string for BigQuery."""
    utc_time = ist_timestamp - IST_OFFSET
    return utc_time.strftime('%Y-%m-%dT%H:%M:%SZ')


def get_ingested_time() -> str:
    """Get current UTC time as IngestedTime (matches data_handler.py format)."""
    return datetime.datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')


# ==========================================
# DATA FETCHING
# ==========================================

def get_odbc_connection():
    """Auto-detect ODBC driver and connect to SQL Server."""
    available_drivers = [d for d in pyodbc.drivers() if 'SQL Server' in d]
    if not available_drivers:
        print("ERROR: No SQL Server ODBC driver found!")
        print("Available drivers:", pyodbc.drivers())
        return None

    driver = available_drivers[0]
    print(f"Using ODBC driver: {driver}")

    conn_str = (
        f"DRIVER={{{driver}}};"
        f"SERVER={SQL_CONFIG['server']};"
        f"DATABASE={SQL_CONFIG['database']};"
        f"Trusted_Connection=yes;"
    )
    return pyodbc.connect(conn_str)


def fetch_inverter_data(cursor) -> list:
    """
    Fetch data from all inverter tables.
    Returns list of records matching production device_data format.
    """
    all_rows = []
    ingested_time = get_ingested_time()

    for table_name, device_id in DEVICE_MAP.items():
        last_sync = get_last_sync(table_name)
        print(f"  [{table_name}] Fetching records newer than {last_sync}...")

        try:
            query = f"""
                SELECT TOP {BATCH_SIZE}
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
                print(f"  [{table_name}] No new records.")
                continue

            print(f"  [{table_name}] Found {len(rows)} new records.")

            # Map SQL Server columns -> BigQuery fields
            # 0=TimeCol, 1=DEVICE, 2=ACT_PWR, 3=DC_PWR, 4=TOT_PWR_YLD,
            # 5=DAILY_ENG, 6=APT_PWR, 7=RCT_PWR, 8=PWR_FACT, 9=DC_CRNT,
            # 10=B_PHASE_CRNT, 11=R_PHASE_CRNT, 12=Y_PHASE_CRNT,
            # 13=BR_LINE_VOLT, 14=RY_LINE_VOLT, 15=YB_LINE_VOLT
            for row in rows:
                record = {
                    "Timestamp": ist_to_utc(row[0]),
                    "IngestedTime": ingested_time,
                    "PlantId": PLANT_ID,
                    "DeviceId": device_id,
                    "DTWIN": 0,
                    "PAC": float(row[2]) if row[2] else 0.0,           # ACT_PWR (kW)
                    "PDC": float(row[3]) / 1000.0 if row[3] else 0.0,  # DC_PWR W -> kW
                    "POUT": float(row[4]) * 0.001 if row[4] else 0.0,  # TOT_PWR_YLD -> MWh
                    "E_DAY": float(row[5]) * 0.001 if row[5] else 0.0, # DAILY_ENG -> MWh
                    "PS": float(row[6]) if row[6] else 0.0,            # APT_PWR (kVA)
                    "PQ": float(row[7]) if row[7] else 0.0,            # RCT_PWR (kVAr)
                    "pf": float(row[8]) if row[8] else 0.0,            # PWR_FACT
                    "IDC": float(row[9]) if row[9] else 0.0,           # DC_CRNT (A)
                    "IAC": [
                        float(row[10]) if row[10] else 0.0,  # B_PHASE_CRNT
                        float(row[11]) if row[11] else 0.0,  # R_PHASE_CRNT
                        float(row[12]) if row[12] else 0.0,  # Y_PHASE_CRNT
                    ],
                    "VAC": [
                        float(row[13]) if row[13] else 0.0,  # BR_LINE_VOLT
                        float(row[14]) if row[14] else 0.0,  # RY_LINE_VOLT
                        float(row[15]) if row[15] else 0.0,  # YB_LINE_VOLT
                    ],
                }
                all_rows.append(record)

            # Save last sync for THIS table
            save_last_sync(table_name, rows[-1][0])

        except Exception as e:
            print(f"  [{table_name}] Error: {e}")
            continue

    return all_rows


def fetch_weather_data(cursor) -> list:
    """
    Fetch data from weather (WMS) table.
    Returns list of records matching production weather_data format.
    """
    all_rows = []
    ingested_time = get_ingested_time()
    last_sync = get_last_sync(WEATHER_TABLE)
    print(f"  [{WEATHER_TABLE}] Fetching records newer than {last_sync}...")

    try:
        query = f"""
            SELECT TOP {BATCH_SIZE}
                [TimeCol], [WMS_GHI], [WMS_AIR_TEM], [WMS_WIND_SPEED]
            FROM [{WEATHER_TABLE}]
            WHERE [TimeCol] > ?
            ORDER BY [TimeCol] ASC
        """
        cursor.execute(query, (last_sync,))
        rows = cursor.fetchall()

        if not rows:
            print(f"  [{WEATHER_TABLE}] No new records.")
            return []

        print(f"  [{WEATHER_TABLE}] Found {len(rows)} new records.")

        # 0=TimeCol, 1=WMS_GHI, 2=WMS_AIR_TEM, 3=WMS_WIND_SPEED
        for row in rows:
            record = {
                "Timestamp": ist_to_utc(row[0]),
                "IngestedTime": ingested_time,
                "PlantId": PLANT_ID,
                "DeviceId": WEATHER_DEVICE_ID,
                "DTWIN": 0,
                "GHI": float(row[1]) if row[1] else 0.0,   # W/m2
                "TAMB": float(row[2]) if row[2] else 0.0,   # °C
                "WSPD": float(row[3]) if row[3] else 0.0,   # m/s
            }
            all_rows.append(record)

        save_last_sync(WEATHER_TABLE, rows[-1][0])

    except Exception as e:
        print(f"  [{WEATHER_TABLE}] Error: {e}")

    return all_rows


# ==========================================
# MAIN SYNC LOGIC
# ==========================================

def sync_data():
    """Fetch from SQL Server and insert into BigQuery (separate tables)."""

    # Create BigQuery tables if needed
    if not create_bigquery_tables():
        print("Failed to create BigQuery tables. Exiting.")
        return

    # Connect to SQL Server
    conn = get_odbc_connection()
    if not conn:
        return
    cursor = conn.cursor()

    # Fetch data
    print("\nFetching inverter data...")
    inverter_rows = fetch_inverter_data(cursor)

    print("\nFetching weather data...")
    weather_rows = fetch_weather_data(cursor)
    conn.close()

    if not inverter_rows and not weather_rows:
        print("\nNo new data from any table.")
        return

    # Auth with BigQuery
    credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
    bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

    # Insert inverter data → device_data table
    if inverter_rows:
        try:
            print(f"\nInserting {len(inverter_rows)} inverter records into {DEVICE_TABLE_ID}...")
            errors = bq_client.insert_rows_json(FULL_DEVICE_TABLE, inverter_rows)
            if not errors:
                print(f"  ✓ {len(inverter_rows)} inverter records inserted.")
            else:
                print(f"  BigQuery Errors (first 3): {errors[:3]}")
        except Exception as e:
            print(f"  Inverter insertion error: {e}")

    # Insert weather data → weather_data table
    if weather_rows:
        try:
            print(f"\nInserting {len(weather_rows)} weather records into {WEATHER_TABLE_ID}...")
            errors = bq_client.insert_rows_json(FULL_WEATHER_TABLE, weather_rows)
            if not errors:
                print(f"  ✓ {len(weather_rows)} weather records inserted.")
            else:
                print(f"  BigQuery Errors (first 3): {errors[:3]}")
        except Exception as e:
            print(f"  Weather insertion error: {e}")


def verify_data():
    """Verify data was inserted correctly in both tables."""
    print("\n" + "=" * 60)
    print("VERIFICATION")
    print("=" * 60)

    credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
    bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)

    # --- Verify device_data ---
    try:
        query = f"""
            SELECT Timestamp, IngestedTime, DeviceId, DTWIN, PAC, PDC, E_DAY
            FROM `{FULL_DEVICE_TABLE}`
            WHERE PlantId = '{PLANT_ID}'
            ORDER BY Timestamp DESC
            LIMIT 5
        """
        results = list(bq_client.query(query).result())
        print(f"\n[device_data] Recent records:")
        print(f"  {'Timestamp':<22} {'IngestedTime':<22} {'DeviceId':<26} {'DTWIN':<6} {'PAC':<8} {'PDC':<8}")
        print("  " + "-" * 95)
        for row in results:
            ts = row.Timestamp.strftime('%Y-%m-%d %H:%M') if row.Timestamp else "-"
            it = row.IngestedTime.strftime('%Y-%m-%d %H:%M') if row.IngestedTime else "-"
            print(f"  {ts:<22} {it:<22} {row.DeviceId:<26} {row.DTWIN:<6} {row.PAC:<8.2f} {row.PDC:<8.2f}")

        count = list(bq_client.query(
            f"SELECT COUNT(*) as total FROM `{FULL_DEVICE_TABLE}` WHERE PlantId = '{PLANT_ID}'"
        ).result())[0].total
        print(f"  Total inverter records: {count}")
    except Exception as e:
        print(f"  device_data verification error: {e}")

    # --- Verify weather_data ---
    try:
        query = f"""
            SELECT Timestamp, IngestedTime, DeviceId, DTWIN, GHI, TAMB, WSPD
            FROM `{FULL_WEATHER_TABLE}`
            WHERE PlantId = '{PLANT_ID}'
            ORDER BY Timestamp DESC
            LIMIT 5
        """
        results = list(bq_client.query(query).result())
        print(f"\n[weather_data] Recent records:")
        print(f"  {'Timestamp':<22} {'IngestedTime':<22} {'DeviceId':<26} {'DTWIN':<6} {'GHI':<8} {'TAMB':<8} {'WSPD':<8}")
        print("  " + "-" * 105)
        for row in results:
            ts = row.Timestamp.strftime('%Y-%m-%d %H:%M') if row.Timestamp else "-"
            it = row.IngestedTime.strftime('%Y-%m-%d %H:%M') if row.IngestedTime else "-"
            print(f"  {ts:<22} {it:<22} {row.DeviceId:<26} {row.DTWIN:<6} {row.GHI:<8.1f} {row.TAMB:<8.1f} {row.WSPD:<8.2f}")

        count = list(bq_client.query(
            f"SELECT COUNT(*) as total FROM `{FULL_WEATHER_TABLE}` WHERE PlantId = '{PLANT_ID}'"
        ).result())[0].total
        print(f"  Total weather records: {count}")
    except Exception as e:
        print(f"  weather_data verification error: {e}")


# ==========================================
# ENTRY POINT
# ==========================================

if __name__ == "__main__":
    print("=" * 60)
    print("Tanivi Solar - Realtime Data Sync (Production-Aligned)")
    print("=" * 60)
    print(f"PlantId:    {PLANT_ID}")
    print(f"Dataset:    {DATASET_ID}")
    print(f"Inverters:  {list(DEVICE_MAP.keys())} → device_data")
    print(f"Weather:    {WEATHER_TABLE} → weather_data")
    print(f"Timestamps: IST → UTC (subtract 5:30)")
    print(f"DTWIN:      0 (measured data)")
    print(f"IngestedTime: Added to every record")
    print("=" * 60)

    # Check if credentials file exists
    if not os.path.exists(BQ_KEY_FILE):
        print(f"BigQuery credentials file not found: {BQ_KEY_FILE}")
        print("Please ensure your service account JSON file is in the same directory.")
        exit(1)

    # Continuous realtime loop
    print(f"\nRunning in realtime mode (every {SYNC_INTERVAL_SECONDS} seconds)")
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
