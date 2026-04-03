"""
data-ingestion-tanvi-backfill.py
---------------------------------
MANUAL BACKFILL tool for Tanivi Solar.
Run this to fill in any missing date ranges for inverters and/or weather.

Usage:
  python data-ingestion-tanvi-backfill.py --start 2025-06-01 --end 2025-06-30
  python data-ingestion-tanvi-backfill.py --start 2025-01-01 --end 2025-03-31 --target devices
  python data-ingestion-tanvi-backfill.py --start 2025-11-01 --end 2025-11-30 --target weather
  python data-ingestion-tanvi-backfill.py --start 2026-01-01 --end 2026-04-01 --device INVERTER1

Arguments:
  --start     Start datetime (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS)  [REQUIRED]
  --end       End datetime   (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS)  [REQUIRED]
  --target    What to backfill: 'devices' | 'weather' | 'all'     [default: all]
  --device    Specific inverter table name (e.g. INVERTER1)        [optional, default: all inverters]
  --dry-run   Print what would be done without uploading to BQ     [optional]
"""

import argparse
import datetime
import json
import os
import sys
import pyodbc
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from google.cloud import bigquery
from google.oauth2 import service_account

# ─── Config (same as realtime script) ──────────────────────────────────────────

SQL_CONFIG = {
    'server':   'DESKTOP-KS8KH7J',
    'database': 'ipower',
    'user':     'tanivi_db',
    'password': 'default123',
}

BQ_KEY_FILE    = 'solex-onm-c8ace501a88a.json'
PROJECT_ID     = 'solex-onm'
DATASET_ID     = 'solin_db'
DEVICE_TABLE_ID  = 'device_data'
WEATHER_TABLE_ID = 'weather_data'
PLANT_ID       = 'OA1WQwgsaNtiNIZZMo6J'
BATCH_SIZE     = 50000

DEVICE_MAP = {
    'INVERTER1': '7Op6uwRGfS9r902Ejko3',
    'INVERTER2': '9Cx5ygW5e372lRhPW8Nm',
    'INVERTER3': 'x1oB84LlOjVqRXfU9ZiG',
}
WEATHER_TABLE     = 'WMS'
WEATHER_DEVICE_ID = 'dMmzSjvL8hUKEIQEb5SR'

# Data is already in UTC, no offset needed.
# IST_OFFSET = datetime.timedelta(hours=5, minutes=30)
TABLE_SCHEMAS = {}

# ─── Helpers ──────────────────────────────────────────────────────────────────

def format_utc(dt):
    if not dt: return None
    return dt.strftime('%Y-%m-%dT%H:%M:%SZ')

def get_ingested_time():
    return datetime.datetime.now(datetime.UTC).strftime('%Y-%m-%dT%H:%M:%SZ')

def parse_arg_date(s: str) -> datetime.datetime:
    for fmt in ('%Y-%m-%d %H:%M:%S', '%Y-%m-%d'):
        try:
            return datetime.datetime.strptime(s, fmt)
        except ValueError:
            continue
    print(f"ERROR: Cannot parse date '{s}'. Use format YYYY-MM-DD or YYYY-MM-DD HH:MM:SS")
    sys.exit(1)

def get_table_schema(bq_client, table_id):
    try:
        table = bq_client.get_table(f"{PROJECT_ID}.{DATASET_ID}.{table_id}")
        return {f.name: f for f in table.schema}
    except Exception as e:
        print(f"  Warning: Could not fetch schema for {table_id}: {e}")
        return None

def map_record(record, schema_dict):
    if not schema_dict: return record
    mapped = {}
    for field, field_obj in schema_dict.items():
        mode = field_obj.mode
        if field in record:
            val = record[field]
            if mode == "REPEATED" and not isinstance(val, list):
                mapped[field] = [val] if val is not None else []
            elif mode != "REPEATED" and isinstance(val, list):
                mapped[field] = val[0] if val else None
            else:
                mapped[field] = val
    return mapped

def insert_to_bigquery(bq_client, table_id, records, dry_run=False):
    if not records: return True
    if dry_run:
        print(f"  [DRY-RUN] Would upsert {len(records)} records to {table_id}")
        return True

    target_table_full = f"{PROJECT_ID}.{DATASET_ID}.{table_id}"
    staging_table_id = f"{table_id}_staging"
    staging_table_full = f"{PROJECT_ID}.{DATASET_ID}.{staging_table_id}"

    # 1. Create/Replace staging table
    try:
        bq_client.query(f"CREATE OR REPLACE TABLE `{staging_table_full}` LIKE `{target_table_full}`").result()
    except Exception as e:
        print(f"  Error creating staging table: {e}")
        return False

    # 2. Load batch into staging table
    schema_dict = TABLE_SCHEMAS.get(table_id)
    job_config = bigquery.LoadJobConfig(
        write_disposition="WRITE_TRUNCATE",
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=list(schema_dict.values()) if (schema_dict and hasattr(schema_dict, 'values')) else None
    )
    try:
        load_job = bq_client.load_table_from_json(records, staging_table_full, job_config=job_config)
        load_job.result()
    except Exception as e:
        print(f"  BigQuery Staging Load Error: {e}")
        return False

    # 3. Construct MERGE statement
    schema_dict = TABLE_SCHEMAS.get(table_id)
    if not schema_dict or not hasattr(schema_dict, 'keys'):
        print(f"  Warning: No schema found for {table_id}, falling back to append.")
        job_config.write_disposition = "WRITE_APPEND"
        try:
            bq_client.load_table_from_json(records, target_table_full, job_config=job_config).result()
            return True
        except Exception as e:
            print(f"  BigQuery Fallback Load Error: {e}")
            return False

    # IMPORTANT: Only MERGE fields that are actually in our records
    # This prevents overwriting existing columns (like PIN) with NULL
    provided_fields = set()
    for r in records: provided_fields.update(r.keys())

    all_fields = [f for f in schema_dict.keys() if f in provided_fields]
    update_fields = [f for f in all_fields if f not in ("Timestamp", "PlantId", "DeviceId")]
    
    update_set = ", ".join([f"T.{f} = S.{f}" for f in update_fields])
    insert_cols = ", ".join(all_fields)
    insert_vals = ", ".join([f"S.{f}" for f in all_fields])

    merge_sql = f"""
        MERGE INTO `{target_table_full}` T
        USING `{staging_table_full}` S
        ON T.PlantId = S.PlantId AND T.DeviceId = S.DeviceId AND T.Timestamp = S.Timestamp
        WHEN MATCHED THEN
          UPDATE SET {update_set}
        WHEN NOT MATCHED THEN
          INSERT ({insert_cols})
          VALUES ({insert_vals})
    """

    try:
        print(f"  Merging {len(records)} records into {table_id}...")
        bq_client.query(merge_sql).result()
        print(f"  Successfully upserted {len(records)} records.")
        return True
    except Exception as e:
        print(f"  BigQuery Merge Error: {e}")
        return False


# ─── Backfill Functions ────────────────────────────────────────────────────────

def backfill_inverter(cursor, bq_client, table_name, device_id, start_dt, end_dt, dry_run):
    """Backfill a single inverter table between start_dt and end_dt."""
    print(f"\n  [{table_name}] Backfilling {start_dt} -> {end_dt}")
    ingested_time = get_ingested_time()
    current = start_dt
    total = 0

    while current < end_dt:
        query = f"""
            SELECT TOP {BATCH_SIZE} * FROM (
                SELECT [TimeCol],[DEVICE],[ACT_PWR],[TOT_PWR_YLD],[APT_PWR],[RCT_PWR],
                       [PWR_FACT],[DC_CRNT],[B_PHASE_CRNT],[R_PHASE_CRNT],[Y_PHASE_CRNT],
                       [BR_LINE_VOLT],[RY_LINE_VOLT],[YB_LINE_VOLT],
                       ROW_NUMBER() OVER (PARTITION BY (DATEDIFF(minute,0,[TimeCol])/5) ORDER BY [TimeCol] ASC) as rn
                FROM [ipower].[dbo].[{table_name}]
                WHERE CAST([TimeCol] AS DATETIME) > ? AND CAST([TimeCol] AS DATETIME) <= ?
            ) t WHERE rn = 1 ORDER BY [TimeCol] ASC
        """
        try:
            cursor.execute(query, (current, end_dt))
            rows = cursor.fetchall()
        except Exception as e:
            print(f"  SQL Error: {e}")
            break

        if not rows:
            break

        records = []
        for row in rows:
            act_pwr = float(row[2] or 0)
            dc_crnt = float(row[7] or 0)
            if act_pwr < 0 or act_pwr > 1000 or dc_crnt < 0 or dc_crnt > 2000:
                continue
            rec = map_record({
                "Timestamp":    format_utc(row[0]),
                "IngestedTime": ingested_time,
                "PlantId":      PLANT_ID,
                "DeviceId":     device_id,
                "DTWIN":        0,
                "PAC":  act_pwr * 1000.0,
                "PDC":  dc_crnt * 1000.0,
                "POUT": float(row[3] or 0),
                "PS":   float(row[4] or 0),
                "PQ":   float(row[5] or 0),
                "pf":   float(row[6] or 0),
                "IAC":  [float(row[8] or 0), float(row[9] or 0), float(row[10] or 0)],
                "VAC":  [float(row[11] or 0), float(row[12] or 0), float(row[13] or 0)],
            }, TABLE_SCHEMAS.get(DEVICE_TABLE_ID))
            records.append(rec)

        print(f"    Fetched {len(rows)} rows, {len(records)} valid (from {current})")
        insert_to_bigquery(bq_client, DEVICE_TABLE_ID, records, dry_run)
        total += len(records)
        current = rows[-1][0]
        if len(rows) < BATCH_SIZE:
            break

    print(f"  [{table_name}] Done. Total {total} valid records backfilled.")
    return total

def backfill_weather(cursor, bq_client, start_dt, end_dt, dry_run):
    """Backfill WMS weather table between start_dt and end_dt."""
    print(f"\n  [{WEATHER_TABLE}] Backfilling {start_dt} -> {end_dt}")
    ingested_time = get_ingested_time()
    current = start_dt
    total = 0

    while current < end_dt:
        query = f"""
            SELECT TOP {BATCH_SIZE} * FROM (
                SELECT [TimeCol],[WMS_GHI],[WMS_AIR_TEM],[WMS_WIND_SPEED],
                       ROW_NUMBER() OVER (PARTITION BY (DATEDIFF(minute,0,[TimeCol])/5) ORDER BY [TimeCol] ASC) as rn
                FROM [ipower].[dbo].[{WEATHER_TABLE}]
                WHERE CAST([TimeCol] AS DATETIME) > ? AND CAST([TimeCol] AS DATETIME) <= ?
            ) t WHERE rn = 1 ORDER BY [TimeCol] ASC
        """
        try:
            cursor.execute(query, (current, end_dt))
            rows = cursor.fetchall()
        except Exception as e:
            print(f"  SQL Error: {e}")
            break

        if not rows:
            break

        records = [map_record({
            "Timestamp":    format_utc(row[0]),
            "IngestedTime": ingested_time,
            "PlantId":      PLANT_ID,
            "DeviceId":     WEATHER_DEVICE_ID,
            "DTWIN":        0,
            "GHI":  float(row[1] or 0),
            "TAMB": float(row[2] or 0),
            "WSPD": float(row[3] or 0),
        }, TABLE_SCHEMAS.get(WEATHER_TABLE_ID)) for row in rows]

        print(f"    Fetched {len(rows)} rows (from {current})")
        insert_to_bigquery(bq_client, WEATHER_TABLE_ID, records, dry_run)
        total += len(records)
        current = rows[-1][0]
        if len(rows) < BATCH_SIZE:
            break

    print(f"  [{WEATHER_TABLE}] Done. Total {total} records backfilled.")
    return total

# ─── API Server ───────────────────────────────────────────────────────────────

def run_api_server(port=5000):
    class BackfillHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path != '/backfill':
                self.send_response(404)
                self.end_headers()
                return

            params = parse_qs(parsed.query)
            start_str = params.get('start', [None])[0]
            end_str   = params.get('end', [None])[0]
            target    = params.get('target', ['all'])[0]
            device    = params.get('device', [None])[0]
            dry_run   = params.get('dry_run', ['false'])[0].lower() == 'true'

            if not start_str or not end_str:
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"ERROR: 'start' and 'end' parameters are required (YYYY-MM-DD)")
                return

            self.send_response(200)
            self.send_header('Content-type', 'text/plain')
            self.end_headers()
            self.wfile.write(f"Starting backfill: {start_str} to {end_str} (target={target})\n".encode())
            
            try:
                # Trigger the main logic synchronously
                if not start_str or not end_str:
                    raise ValueError("Start and end dates are required")

                start_dt = parse_arg_date(str(start_str))
                end_dt   = parse_arg_date(str(end_str))
                
                # We need to re-initialize connections inside the request or use globals
                # For this tool, we'll re-run the main logic setup
                credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
                bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)
                TABLE_SCHEMAS[DEVICE_TABLE_ID]  = get_table_schema(bq_client, DEVICE_TABLE_ID)
                TABLE_SCHEMAS[WEATHER_TABLE_ID] = get_table_schema(bq_client, WEATHER_TABLE_ID)

                cs = (f"Driver={{SQL Server}};Server={SQL_CONFIG['server']};Database={SQL_CONFIG['database']};UID={SQL_CONFIG['user']};PWD={SQL_CONFIG['password']};")
                conn = pyodbc.connect(cs)
                cursor = conn.cursor()
                
                grand_total = 0
                if target in ("all", "devices"):
                    target_devices = {device: DEVICE_MAP[device]} if device else DEVICE_MAP
                    for t_name, d_id in target_devices.items():
                        n = backfill_inverter(cursor, bq_client, t_name, d_id, start_dt, end_dt, dry_run)
                        grand_total += n
                if target in ("all", "weather"):
                    n = backfill_weather(cursor, bq_client, start_dt, end_dt, dry_run)
                    grand_total += n
                
                conn.close()
                self.wfile.write(f"\nBackfill complete. Total records: {grand_total}\n".encode())
            except Exception as e:
                self.wfile.write(f"\nERROR during backfill: {str(e)}\n".encode())

    server = HTTPServer(('0.0.0.0', port), BackfillHandler)
    print(f"  API Server started at http://localhost:{port}/backfill")
    print(f"  Example: curl \"http://localhost:{port}/backfill?start=2025-01-01&end=2025-01-02\"")
    server.serve_forever()

# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Tanivi Solar Manual Backfill Tool")
    parser.add_argument("--start",   required=True,  help="Start date (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS)")
    parser.add_argument("--end",     required=True,  help="End date   (YYYY-MM-DD or YYYY-MM-DD HH:MM:SS)")
    parser.add_argument("--target",  default="all",  choices=["all", "devices", "weather"],
                        help="What to backfill (default: all)")
    parser.add_argument("--device",  default=None,   help="Specific inverter table (e.g. INVERTER1). Default: all inverters")
    parser.add_argument("--dry-run", action="store_true", help="Preview only, no actual upload")
    parser.add_argument("--api",     action="store_true", help="Start HTTP API server mode")
    parser.add_argument("--port",    type=int, default=5000, help="Port for API server (default: 5000)")
    args = parser.parse_args()

    if args.api:
        print("=" * 60)
        print("Tanivi Solar - Backfill API Mode")
        print("=" * 60)
        run_api_server(args.port)
        return

    start_dt = parse_arg_date(args.start)
    end_dt   = parse_arg_date(args.end)

    if start_dt >= end_dt:
        print("ERROR: --start must be before --end")
        sys.exit(1)

    print("=" * 60)
    print("Tanivi Solar - Manual Backfill Tool")
    print("=" * 60)
    print(f"  Start:   {start_dt}")
    print(f"  End:     {end_dt}")
    print(f"  Target:  {args.target}")
    print(f"  Device:  {args.device or 'all inverters'}")
    print(f"  Dry-Run: {args.dry_run}")
    print("=" * 60)

    if not os.path.exists(BQ_KEY_FILE):
        print(f"ERROR: Key file not found: {BQ_KEY_FILE}")
        sys.exit(1)

    # Setup BigQuery
    credentials = service_account.Credentials.from_service_account_file(BQ_KEY_FILE)
    bq_client = bigquery.Client(credentials=credentials, project=PROJECT_ID)
    TABLE_SCHEMAS[DEVICE_TABLE_ID]  = get_table_schema(bq_client, DEVICE_TABLE_ID)
    TABLE_SCHEMAS[WEATHER_TABLE_ID] = get_table_schema(bq_client, WEATHER_TABLE_ID)

    # Setup SQL
    cs = (
        "Driver={SQL Server};"
        f"Server={SQL_CONFIG['server']};"
        f"Database={SQL_CONFIG['database']};"
        f"UID={SQL_CONFIG['user']};"
        f"PWD={SQL_CONFIG['password']};"
    )
    try:
        conn = pyodbc.connect(cs)
        cursor = conn.cursor()
        print("  SQL Server connected OK")
    except Exception as e:
        print(f"  SQL Connection Error: {e}")
        sys.exit(1)

    grand_total = 0

    # Backfill devices
    if args.target in ("all", "devices"):
        target_devices = {}
        if args.device:
            if args.device not in DEVICE_MAP:
                print(f"ERROR: Unknown device '{args.device}'. Valid: {list(DEVICE_MAP.keys())}")
                sys.exit(1)
            target_devices = {args.device: DEVICE_MAP[args.device]}
        else:
            target_devices = DEVICE_MAP

        for table_name, device_id in target_devices.items():
            n = backfill_inverter(cursor, bq_client, table_name, device_id, start_dt, end_dt, args.dry_run)
            grand_total += n

    # Backfill weather
    if args.target in ("all", "weather"):
        n = backfill_weather(cursor, bq_client, start_dt, end_dt, args.dry_run)
        grand_total += n

    conn.close()

    print("\n" + "=" * 60)
    print(f"Backfill complete. Grand total: {grand_total} records")
    if args.dry_run:
        print("(DRY-RUN: nothing was actually uploaded)")
    print("=" * 60)

if __name__ == "__main__":
    main()