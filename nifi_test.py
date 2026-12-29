import requests
import pyodbc
import uuid
import json , time
import urllib3
from datetime import datetime, timezone, timedelta
from pathlib import Path

# ============================================================
# CONFIG - NIFI
# ============================================================
NIFI_URL = "https://vnarmnifip01.wih.wistron:9443"
API_URL = f"{NIFI_URL}/nifi-api"
NIFI_USERNAME = "V21070066"
NIFI_PASSWORD = "ABCxyz!123456789"
VERIFY_SSL = False
REQUEST_TIMEOUT = 30
ROOT_ID = "root"

# ============================================================
# CONFIG - SQL SERVER
# ============================================================
SQL_SERVER = "10.69.22.51"
SQL_DATABASE = "vnpowerbi"
SQL_USERNAME = "vnpowerbi"
SQL_PASSWORD = "WisPowbi@2024"
SQL_DRIVER = "ODBC Driver 17 for SQL Server"

# ============================================================
# OUTPUT
# ============================================================
OUTPUT_DIR = Path("nifi_output")
SAVE_JSON = True

# Giới hạn độ dài chuỗi cho các cột VARCHAR/NVARCHAR trong SQL Server
MAX_STRING_LENGTH_SQL = 4000

# ============================================================
# SSL WARNING
# ============================================================
if not VERIFY_SSL:
    urllib3.disable_warnings(
        urllib3.exceptions.InsecureRequestWarning
    )

# ============================================================
# GLOBAL SESSION
# ============================================================
session = requests.Session()
session.verify = VERIFY_SSL

# ============================================================
# UTILITY FUNCTIONS
# ============================================================
def now_string():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + 'Z'

def robust_int(value, default=0, field_name="N/A", context="N/A"):
    if value is None: return default
    try: return int(value)
    except (ValueError, TypeError):
        if isinstance(value, str):
            cleaned_value = ''.join(filter(str.isdigit, value))
            if cleaned_value:
                try: return int(cleaned_value)
                except (ValueError, TypeError): pass
        print(f"[WARNING] Failed to convert '{value}' (Type: {type(value)}) to int for field '{field_name}' in context '{context}'. Returning default {default}.")
        return default

def robust_float(value, default=0.0, field_name="N/A", context="N/A"):
    if value is None: return default
    try: return float(value)
    except (ValueError, TypeError):
        if isinstance(value, str):
            cleaned_value = ''.join(c for c in value if c.isdigit() or c == '.')
            if cleaned_value:
                try: return float(cleaned_value)
                except (ValueError, TypeError): pass
        print(f"[WARNING] Failed to convert '{value}' (Type: {type(value)}) to float for field '{field_name}' in context '{context}'. Returning default {default}.")
        return default

def safe_string(value):
    if value is None: return ""
    return str(value)

def truncate_string(s, max_len=MAX_STRING_LENGTH_SQL):
    if s is None: return None
    s_str = safe_string(s)
    if len(s_str) > max_len:
        return s_str[:max_len]
    return s_str

class DateTimeEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, datetime):
            return obj.isoformat()
        return super().default(obj)

def json_string(value):
    if value is None: return None
    try: return json.dumps(value, ensure_ascii=False, cls=DateTimeEncoder)
    except Exception: return str(value)

# ============================================================
# NIFI API INTERACTION
# ============================================================
def nifi_get(token, endpoint, params=None, retries=3):
    url = f"{API_URL}{endpoint}"
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            response = session.get(url, headers=headers, params=params, timeout=REQUEST_TIMEOUT)
            if response.status_code == 401: raise Exception("401 Unauthorized")
            if response.status_code == 403: raise Exception(f"403 Forbidden: {endpoint}")
            if response.status_code == 404: raise Exception(f"404 Not Found: {endpoint}")
            response.raise_for_status()
            return response.json()
        except Exception as e:
            last_error = e
            print(f"[WARNING] GET failed (attempt {attempt}/{retries}): {endpoint} - {e}")
    raise last_error

def get_token():
    url = f"{API_URL}/access/token"
    data = {"username": NIFI_USERNAME, "password": NIFI_PASSWORD}
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    print("=" * 70)
    print("NiFi Login")
    print("=" * 70)
    response = session.post(url, data=data, headers=headers, timeout=REQUEST_TIMEOUT)
    if response.status_code != 200:
        print("[ERROR] NiFi login failed")
        print("Status:", response.status_code)
        print(response.text)
        response.raise_for_status()
    token = response.text.strip()
    print("[OK] NiFi login successful")
    return token

def get_process_group(token, group_id):
    return nifi_get(token, f"/flow/process-groups/{group_id}")

def get_bulletins(token):
    try:
        data = nifi_get(token, "/flow/bulletin-board")
        return data
    except Exception as e:
        print(f"[WARNING] Bulletin API failed: {e}")
        return {}

# ============================================================
# DATA PARSING AND METRICS EXTRACTION
# ============================================================
def get_status_snapshot(status):
    if not isinstance(status, dict): return {}
    aggregate = status.get("aggregateSnapshot")
    if isinstance(aggregate, dict): return aggregate
    return status

def get_processor_metrics(processor):
    status = processor.get("status", {})
    snapshot = get_status_snapshot(status)
    component = processor.get("component", {})

    run_status = status.get("runStatus") or snapshot.get("runStatus") or ""
    active_threads = status.get("activeThreadCount") or snapshot.get("activeThreadCount") or component.get("activeThreadCount") or 0
    flow_files_in = snapshot.get("flowFilesIn") or status.get("flowFilesIn") or 0
    flow_files_out = snapshot.get("flowFilesOut") or status.get("flowFilesOut") or 0
    bytes_in = snapshot.get("bytesIn") or status.get("bytesIn") or 0
    bytes_out = snapshot.get("bytesOut") or status.get("bytesOut") or 0
    bytes_read = snapshot.get("bytesRead") or status.get("bytesRead") or 0
    bytes_written = snapshot.get("bytesWritten") or status.get("bytesWritten") or 0
    task_count = snapshot.get("taskCount") or snapshot.get("tasks") or status.get("taskCount") or 0
    terminated_thread_count = status.get("terminatedThreadCount") or status.get("terminatedThreadCount") or 0

    return {
        "run_status": safe_string(run_status),
        "active_thread_count": robust_int(active_threads, field_name="active_thread_count", context="processor_metrics"),
        "terminated_thread_count": robust_int(terminated_thread_count, field_name="terminated_thread_count", context="processor_metrics"),
        "flow_files_in": robust_int(flow_files_in, field_name="flow_files_in", context="processor_metrics"),
        "flow_files_out": robust_int(flow_files_out, field_name="flow_files_out", context="processor_metrics"),
        "bytes_in": robust_int(bytes_in, field_name="bytes_in", context="processor_metrics"),
        "bytes_out": robust_int(bytes_out, field_name="bytes_out", context="processor_metrics"),
        "bytes_read": robust_int(bytes_read, field_name="bytes_read", context="processor_metrics"),
        "bytes_written": robust_int(bytes_written, field_name="bytes_written", context="processor_metrics"),
        "tasks": robust_int(task_count, field_name="tasks", context="processor_metrics")
    }

def processor_health(configured_state, run_status, validation_errors):
    configured_state = safe_string(configured_state).upper()
    run_status = safe_string(run_status).upper()

    if validation_errors: return "CRITICAL"
    if configured_state == "DISABLED": return "CRITICAL"
    if run_status in ("INVALID", "STOPPED", "DISABLED"): return "CRITICAL"
    if run_status in ("STARTING", "STOPPING"): return "WARNING"
    if run_status in ("RUNNING", "RUNNING_WITH_ERRORS"): return "HEALTHY"
    return "UNKNOWN"

def get_connection_metrics(connection):
    status = connection.get("status", {})
    snapshot = get_status_snapshot(status)
    component = connection.get("component", {})

    queued_count = snapshot.get("queuedCount") or snapshot.get("flowFilesQueued") or 0
    queued_size = snapshot.get("queuedSize") or snapshot.get("bytesQueued") or 0
    flow_files_in = snapshot.get("flowFilesIn") or 0
    flow_files_out = snapshot.get("flowFilesOut") or 0
    bytes_in = snapshot.get("bytesIn") or 0
    bytes_out = snapshot.get("bytesOut") or 0

    bp_object = component.get("backPressureObjectThreshold")
    bp_data_size = component.get("backPressureDataSizeThreshold")

    queue_percent = 0
    valid_bp_object = robust_int(bp_object, field_name="backPressureObjectThreshold", context="connection_metrics")
    if valid_bp_object > 0:
        queue_percent = (robust_int(queued_count, field_name="queued_count", context="connection_metrics") / valid_bp_object) * 100

    if queue_percent >= 90: health = "CRITICAL"
    elif queue_percent >= 70: health = "WARNING"
    else: health = "HEALTHY"

    return {
        "queued_count": robust_int(queued_count, field_name="queued_count", context="connection_metrics"),
        "queued_size": robust_int(queued_size, field_name="queued_size", context="connection_metrics"),
        "back_pressure_object_threshold": valid_bp_object,
        "back_pressure_data_size_threshold": bp_data_size,
        "queue_percent": round(queue_percent, 2),
        "flow_files_in": robust_int(flow_files_in, field_name="flow_files_in", context="connection_metrics"),
        "flow_files_out": robust_int(flow_files_out, field_name="flow_files_out", context="connection_metrics"),
        "bytes_in": robust_int(bytes_in, field_name="bytes_in", context="connection_metrics"),
        "bytes_out": robust_int(bytes_out, field_name="bytes_out", context="connection_metrics"),
        "health": health
    }

def parse_process_group(data, group_id, group_name, group_path, collect_time):
    process_group_flow = data.get("processGroupFlow", {})
    flow = process_group_flow.get("flow", {})

    child_groups = flow.get("processGroups", [])
    processors = flow.get("processors", [])
    connections = flow.get("connections", [])

    process_group_record = {
        "collect_time": collect_time,
        "group_id": group_id, "group_name": group_name, "group_path": group_path,
        "parent_group_id": process_group_flow.get("parentGroupId"),
        "processor_count": len(processors),
        "connection_count": len(connections),
        "child_process_group_count": len(child_groups)
    }

    processor_records = []
    for processor in processors:
        component = processor.get("component", {})
        processor_id = processor.get("id") or component.get("id")
        processor_name = component.get("name") or processor.get("name") or ""
        processor_type = component.get("type") or processor.get("type") or ""
        configured_state = component.get("state") or ""
        validation_errors = component.get("validationErrors", [])
        metrics = get_processor_metrics(processor)
        health = processor_health(configured_state, metrics["run_status"], validation_errors)

        processor_record = {
            "collect_time": collect_time, "group_id": group_id, "group_name": group_name, "group_path": group_path,
            "processor_id": processor_id, "processor_name": processor_name, "processor_type": processor_type,
            "configured_state": configured_state, "run_status": metrics["run_status"],
            "active_thread_count": metrics["active_thread_count"], "terminated_thread_count": metrics["terminated_thread_count"],
            "flow_files_in": metrics["flow_files_in"], "flow_files_out": metrics["flow_files_out"],
            "bytes_in": metrics["bytes_in"], "bytes_out": metrics["bytes_out"],
            "bytes_read": metrics["bytes_read"], "bytes_written": metrics["bytes_written"],
            "tasks": metrics["tasks"],
            "validation_errors": validation_errors,
            "health": health
        }
        processor_records.append(processor_record)

    connection_records = []
    for connection in connections:
        component = connection.get("component", {})
        connection_id = connection.get("id") or component.get("id")
        connection_name = component.get("name") or ""
        source = component.get("source", {})
        destination = component.get("destination", {})
        metrics = get_connection_metrics(connection)

        connection_record = {
            "collect_time": collect_time, "group_id": group_id, "group_name": group_name, "group_path": group_path,
            "connection_id": connection_id, "connection_name": connection_name,
            "source_id": source.get("id"), "source_name": source.get("name"),
            "destination_id": destination.get("id"), "destination_name": destination.get("name"),
            "queued_count": metrics["queued_count"], "queued_size": metrics["queued_size"],
            "back_pressure_object_threshold": metrics["back_pressure_object_threshold"],
            "back_pressure_data_size_threshold": metrics["back_pressure_data_size_threshold"],
            "queue_percent": metrics["queue_percent"],
            "flow_files_in": metrics["flow_files_in"], "flow_files_out": metrics["flow_files_out"],
            "bytes_in": metrics["bytes_in"], "bytes_out": metrics["bytes_out"],
            "health": metrics["health"]
        }
        connection_records.append(connection_record)

    return process_group_record, processor_records, connection_records, child_groups

def scan_process_group(token, group_id, group_name, group_path, collect_time, process_groups, processors, connections, visited_groups):
    if group_id in visited_groups:
        print(f"[WARNING] Duplicate group: {group_id}")
        return
    visited_groups.add(group_id)

    print()
    print(f"[GROUP] {group_path}")

    try:
        data = get_process_group(token, group_id)
    except Exception as e:
        print(f"[ERROR] Cannot get group {group_id}: {e}")
        return

    (pg_record, processor_records, connection_records, child_groups) = parse_process_group(data, group_id, group_name, group_path, collect_time)

    process_groups.append(pg_record)
    processors.extend(processor_records)
    connections.extend(connection_records)

    print(f"        Processors : {len(processor_records)}")
    print(f"        Connections : {len(connection_records)}")
    print(f"        Child groups : {len(child_groups)}")

    for child in child_groups:
        component = child.get("component", {})
        child_id = child.get("id") or component.get("id")
        if not child_id: continue
        child_name = component.get("name") or child.get("name") or ""
        child_path = f"{group_path} > {child_name}"

        scan_process_group(
            token=token, group_id=child_id, group_name=child_name, group_path=child_path,
            collect_time=collect_time,
            process_groups=process_groups, processors=processors, connections=connections,
            visited_groups=visited_groups
        )

def parse_bulletins(bulletin_data, collect_time):
    records = []
    bulletin_board = bulletin_data.get("bulletinBoard", {})
    bulletins = bulletin_board.get("bulletins", [])

    for item in bulletins:
        bulletin = item.get("bulletin", {})
        records.append({
            "collect_time": collect_time,
            "bulletin_id_nifi": bulletin.get("id"),
            "bulletin_timestamp": bulletin.get("timestamp"),
            "group_id": bulletin.get("groupId"),
            "group_name": None,
            "processor_id": bulletin.get("sourceId"),
            "processor_name": bulletin.get("sourceName"),
            "level": bulletin.get("level"),
            "category": bulletin.get("category"),
            "message": bulletin.get("message"),
            "source_type": bulletin.get("sourceType")
        })
    return records

# ============================================================
# SQL DATABASE INTERACTION
# ============================================================
def get_sql_connection():
    connection_string = (
        f"DRIVER={{{SQL_DRIVER}}};"
        f"SERVER={SQL_SERVER};"
        f"DATABASE={SQL_DATABASE};"
        f"UID={SQL_USERNAME};"
        f"PWD={SQL_PASSWORD};"
        f"TrustServerCertificate=yes;"
    )
    return pyodbc.connect(connection_string)

def insert_collection_run(cursor, collection_run_id, collect_time, start_time, end_time, status, process_group_count, processor_count, connection_count, error_count, error_message):
    """Inserts a record into the Fact_IT_nifi_collection_run table using NEWID() and GETDATE() from SQL."""
    if start_time.tzinfo is None: start_time = start_time.replace(tzinfo=timezone.utc)
    if end_time.tzinfo is None: end_time = end_time.replace(tzinfo=timezone.utc)
        
    duration = (end_time - start_time).total_seconds()
    truncated_error_message = truncate_string(error_message, max_len=MAX_STRING_LENGTH_SQL)

    # SQL Query using NEWID() and GETDATE() - 9 parameters
    sql = """
    INSERT INTO dbo.Fact_IT_nifi_collection_run
    (collection_run_id, collect_time, start_time, end_time, duration_seconds, status, process_group_count, processor_count, connection_count, error_count, error_message)
    VALUES (NEWID(), GETDATE(), ?, ?, ?, ?, ?, ?, ?, ?, ?) 
    """ 
    params_to_execute = (
        start_time, 
        end_time,
        robust_float(duration, field_name="duration_seconds", context="insert_collection_run"), 
        safe_string(status), 
        robust_int(process_group_count, field_name="process_group_count", context="insert_collection_run"), 
        robust_int(processor_count, field_name="processor_count", context="insert_collection_run"), 
        robust_int(connection_count, field_name="connection_count", context="insert_collection_run"), 
        robust_int(error_count, field_name="error_count", context="insert_collection_run"), 
        truncated_error_message
    )
    cursor.execute(sql, params_to_execute)

def insert_process_groups(cursor, collection_run_id, rows_data):
    """Inserts multiple process group snapshot records using NEWID() and GETDATE() from SQL."""
    # SQL uses NEWID() for collection_run_id and GETDATE() for collect_time - 7 parameters
    sql = """
    INSERT INTO dbo.Fact_IT_nifi_process_group_snapshot
    (collection_run_id, collect_time, group_id, group_name, group_path, parent_group_id, processor_count, connection_count, child_process_group_count)
    VALUES (NEWID(), GETDATE(), ?, ?, ?, ?, ?, ?, ?) 
    """ 
    rows = []
    for x in rows_data:
        # collect_time_aware is NOT needed here as GETDATE() is used in SQL
        rows.append((
            safe_string(x.get("group_id")), safe_string(x.get("group_name")), safe_string(x.get("group_path")),
            safe_string(x.get("parent_group_id")),
            robust_int(x.get("processor_count", 0), field_name="processor_count", context="insert_process_groups"),
            robust_int(x.get("connection_count", 0), field_name="connection_count", context="insert_process_groups"),
            robust_int(x.get("child_process_group_count", 0), field_name="child_process_group_count", context="insert_process_groups")
        ))
    if rows:
        cursor.fast_executemany = True
        cursor.executemany(sql, rows)

def insert_processors(cursor, collection_run_id, rows_data):

    """Inserts multiple processor snapshot records using NEWID() and GETDATE() from SQL."""
    # SQL uses NEWID() for collection_run_id and GETDATE() for collect_time - 18 parameters
    sql = """
    INSERT INTO dbo.Fact_IT_nifi_processor_snapshot
    (collection_run_id, collect_time, group_id, group_name, group_path, processor_id, processor_name, processor_type, configured_state, run_status, active_thread_count, terminated_thread_count, flow_files_in, flow_files_out, bytes_in, bytes_out, bytes_read, bytes_written, tasks, validation_errors, health)
    VALUES (NEWID(), GETDATE(), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) 
    """ 
    rows = []
    for x in rows_data:
        validation_errors_list = x.get("validation_errors")
        validation_errors_str = None
        if isinstance(validation_errors_list, list):
            validation_errors_str = "\n".join(str(v) for v in validation_errors_list)
        
        truncated_validation_errors = truncate_string(validation_errors_str, max_len=MAX_STRING_LENGTH_SQL)

        # REMOVED: collect_time_aware is NOT needed here as GETDATE() is used in SQL
        # collect_time_aware = x.get("collect_time")
        # if collect_time_aware and collect_time_aware.tzinfo is None:
        #     collect_time_aware = collect_time_aware.replace(tzinfo=timezone.utc)

        rows.append((
            safe_string(x.get("group_id")), safe_string(x.get("group_name")), safe_string(x.get("group_path")),
            safe_string(x.get("processor_id")), safe_string(x.get("processor_name")), safe_string(x.get("processor_type")),
            safe_string(x.get("configured_state")), safe_string(x.get("run_status")),
            x.get("active_thread_count"),
            x.get("terminated_thread_count"),
            x.get("flow_files_in"), x.get("flow_files_out"),
            x.get("bytes_in"), x.get("bytes_out"), x.get("bytes_read"), x.get("bytes_written"),
            x.get("tasks"),
            truncated_validation_errors,
            safe_string(x.get("health"))
        ))
    if rows:
        # print(f"[DEBUG] insert_processors: SQL has {sql.count('?')}, Rows have {len(rows[0]) if rows else 0} params.") # Debug line
        cursor.fast_executemany = True
        cursor.executemany(sql, rows)

def insert_connections(cursor, collection_run_id, rows_data):
    """Inserts multiple connection snapshot records using NEWID() and GETDATE() from SQL."""
    # SQL uses NEWID() for collection_run_id and GETDATE() for collect_time - 19 parameters
    sql = """
    INSERT INTO dbo.Fact_IT_nifi_connection_snapshot
    (collection_run_id, collect_time, group_id, group_name, group_path, connection_id, connection_name, source_id, source_name, destination_id, destination_name, queued_count, queued_size, back_pressure_object_threshold, back_pressure_data_size_threshold, queue_percent, flow_files_in, flow_files_out, bytes_in, bytes_out, health)
    VALUES (NEWID(), GETDATE(), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) 
    """ 
    rows = []
    for x in rows_data:
        bp_data_size_val = x.get("back_pressure_data_size_threshold")
        truncated_bp_data_size = truncate_string(bp_data_size_val, max_len=MAX_STRING_LENGTH_SQL)

        # REMOVED: collect_time_aware is NOT needed here as GETDATE() is used in SQL
        # collect_time_aware = x.get("collect_time")
        # if collect_time_aware and collect_time_aware.tzinfo is None:
        #     collect_time_aware = collect_time_aware.replace(tzinfo=timezone.utc)

        rows.append((
            # No need for collect_time_aware here as GETDATE() is used in SQL
            safe_string(x.get("group_id")), safe_string(x.get("group_name")), safe_string(x.get("group_path")),
            safe_string(x.get("connection_id")), safe_string(x.get("connection_name")),
            safe_string(x.get("source_id")), safe_string(x.get("source_name")),
            safe_string(x.get("destination_id")), safe_string(x.get("destination_name")),
            x.get("queued_count"),
            x.get("queued_size"),
            x.get("back_pressure_object_threshold"),
            truncated_bp_data_size,
            robust_float(x.get("queue_percent", 0), field_name="queue_percent", context="insert_connections"),
            x.get("flow_files_in"), x.get("flow_files_out"),
            x.get("bytes_in"), x.get("bytes_out"),
            safe_string(x.get("health"))
        ))
    if rows:
        # print(f"[DEBUG] insert_connections: SQL has {sql.count('?')}, Rows have {len(rows[0]) if rows else 0} params.") # Debug line
        cursor.fast_executemany = True
        cursor.executemany(sql, rows)

def insert_bulletins(cursor, collection_run_id, rows_data):
    """Inserts multiple bulletin records using NEWID() and GETDATE() from SQL."""
    # SQL uses NEWID() for collection_run_id and GETDATE() for collect_time - 10 parameters
    sql = """
    INSERT INTO dbo.Fact_IT_nifi_bulletin
    (
        collection_run_id,
        collect_time,
        bulletin_id_nifi,
        bulletin_timestamp,
        group_id,
        group_name,
        processor_id,
        processor_name,
        [level],
        category,
        message,
        source_type
    )
    VALUES
    (
        NEWID(),           -- Use SQL Server's NEWID() for collection_run_id
        GETDATE(),         -- Use SQL Server's GETDATE() for collect_time
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
    )
    """
    rows = []
    for x in rows_data:
        message_val = x.get("message")
        message_str = None
        if isinstance(message_val, list):
            message_str = "\n".join(str(v) for v in message_val)
        else:
            message_str = safe_string(message_val)
        
        truncated_message = truncate_string(message_str, max_len=MAX_STRING_LENGTH_SQL)
        from datetime import datetime

        ts = x.get("bulletin_timestamp")

        if ts:
            ts = ts.replace(" ICT", "")
            ts = datetime.strptime(ts, "%H:%M:%S")

        rows.append((
            x.get("bulletin_id_nifi"),
            ts,
            safe_string(x.get("group_id")),
            safe_string(x.get("group_name")),
            safe_string(x.get("processor_id")),
            safe_string(x.get("processor_name")),
            safe_string(x.get("level")),
            safe_string(x.get("category")),
            truncated_message,
            safe_string(x.get("source_type"))
        ))
    if rows:
        # print(f"[DEBUG] insert_bulletins: SQL has {sql.count('?')}, Rows have {len(rows[0]) if rows else 0} params.") # Debug line
        cursor.fast_executemany = True
        cursor.executemany(sql, rows)

def save_to_sql(process_groups, processors, connections, bulletins, start_time, end_time, status="SUCCESS", error_count=0, error_message=None):
    """
    Saves all collected NiFi data to the SQL Server database.
    Handles transaction management (commit/rollback).
    Ensures SQL Server generates collection_run_id and collect_time using NEWID() and GETDATE().
    """
    connection = None

    try:
        print()
        print("=" * 70)
        print("Connecting SQL Server...")
        print("=" * 70)

        connection = get_sql_connection()
        cursor = connection.cursor()

        # COLLECTION RUN
        print("Inserting collection run...")
        # insert_collection_run uses NEWID() and GETDATE(), so pass None for first two params.
        insert_collection_run(
            cursor,
            None, # collection_run_id will be NEWID() in SQL
            None, # collect_time will be GETDATE() in SQL
            start_time, end_time, status, len(process_groups), len(processors), len(connections), error_count, error_message
        )
        connection.commit()

        # PROCESS GROUP
        print("Inserting process groups...")
        # insert_process_groups uses NEWID() and GETDATE(), pass None for collection_run_id.
        insert_process_groups(cursor, None, process_groups)
        connection.commit()

        # PROCESSORS
        print("Inserting processors...")
        insert_processors(cursor, None, processors) # Pass None for collection_run_id
        connection.commit()

        # CONNECTIONS
        print("Inserting connections...")
        insert_connections(cursor, None, connections) # Pass None for collection_run_id
        connection.commit()

        # BULLETINS
        print("Inserting bulletins...")
        # insert_bulletins uses NEWID() and GETDATE(), pass None for collection_run_id.
        print(f"Inserting bulletins... {bulletins}")
        insert_bulletins(cursor, None, bulletins) # Pass None for collection_run_id and collect_time
        connection.commit()

        # COMMIT
        connection.commit()
        cursor.close()

        print()
        print("[OK] SQL Server insert successful")
        print(f"  Process Groups : {len(process_groups)}")
        print(f"  Processors     : {len(processors)}")
        print(f"  Connections    : {len(connections)}")
        print(f"  Bulletins      : {len(bulletins)}")

    except Exception as e:
        print()
        print("[ERROR] SQL insert failed")
        print(f"Error details: {e}")
        if connection:
            connection.rollback() # Rollback transaction on error
        raise # Re-raise the exception
    finally:
        if connection:
            connection.close() # Ensure connection is closed

# ============================================================
# OUTPUT AND REPORTING
# ============================================================
def save_json(filename, data):
    if not SAVE_JSON:
        return

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUTPUT_DIR / filename

    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2, cls=DateTimeEncoder)
        print(f"[JSON] Saved: {path}")
    except Exception as e:
        print(f"[ERROR] Failed to save JSON file {path}: {e}")

def print_summary(process_groups, processors, connections, bulletins):
    print()
    print("=" * 70)
    print("COLLECTION SUMMARY")
    print("=" * 70)

    print(f"Process Groups : {len(process_groups)}")
    print(f"Processors     : {len(processors)}")
    print(f"Connections    : {len(connections)}")
    print(f"Bulletins      : {len(bulletins)}")

    healthy = sum(1 for x in processors if x.get("health") == "HEALTHY")
    warning = sum(1 for x in processors if x.get("health") == "WARNING")
    critical = sum(1 for x in processors if x.get("health") == "CRITICAL")
    unknown = sum(1 for x in processors if x.get("health") == "UNKNOWN")

    print()
    print("PROCESSOR HEALTH")
    print(f"  HEALTHY  : {healthy}")
    print(f"  WARNING  : {warning}")
    print(f"  CRITICAL : {critical}")
    print(f"  UNKNOWN   : {unknown}")

    c_healthy = sum(1 for x in connections if x.get("health") == "HEALTHY")
    c_warning = sum(1 for x in connections if x.get("health") == "WARNING")
    c_critical = sum(1 for x in connections if x.get("health") == "CRITICAL")

    print()
    print("CONNECTION HEALTH")
    print(f"  HEALTHY  : {c_healthy}")
    print(f"  WARNING  : {c_warning}")
    print(f"  CRITICAL : {c_critical}")

    top_queues = sorted(connections, key=lambda x: robust_float(x.get("queue_percent", 0.0), field_name="queue_percent", context="print_summary"), reverse=True)

    print()
    print("TOP QUEUES (by percentage)")
    for x in top_queues[:10]:
        print(f"  {x.get('connection_name')} ({x.get('group_path')}): {x.get('queue_percent')}%")

    print("=" * 70)

# ============================================================
# MAIN EXECUTION FLOW
# ============================================================
def main():
    start_time = datetime.now(timezone.utc) 
    print()
    print("=" * 70)
    print("NiFi Monitoring Collector")
    print("=" * 70)
    print(f"NiFi URL: {NIFI_URL}")
    print(f"Collection Start Time (UTC): {start_time}")

    process_groups = []
    processors = []
    connections = []
    bulletins = []
    visited_groups = set()
    collect_time = datetime.now(timezone.utc)

    token = None
    try:
        token = get_token()
    except Exception as e:
        print(f"[FATAL] NiFi login failed: {e}")
        return

    try:
        scan_process_group(
            token=token,
            group_id=ROOT_ID, group_name="root", group_path="root",
            collect_time=collect_time,
            process_groups=process_groups, processors=processors, connections=connections,
            visited_groups=visited_groups
        )
    except Exception as e:
        print(f"[ERROR] Process Group scan failed: {e}")

    try:
        bulletin_data = get_bulletins(token)
        bulletins = parse_bulletins(bulletin_data, collect_time)
    except Exception as e:
        print(f"[WARNING] Bulletin parsing failed: {e}")

    end_time = datetime.now(timezone.utc)

    save_json("process_groups.json", process_groups)
    save_json("processors.json", processors)
    save_json("connections.json", connections)
    save_json("bulletins.json", bulletins)
    save_json("nifi_monitor.json", {
        "collect_time": collect_time,
        "process_groups": process_groups,
        "processors": processors,
        "connections": connections,
        "bulletins": bulletins
    })

    try:
        save_to_sql(
            process_groups=process_groups,
            processors=processors,
            connections=connections,
            bulletins=bulletins,
            start_time=start_time,
            end_time=end_time,
            status="SUCCESS"
        )
    except Exception as e:
        print()
        print("[ERROR] Critical: Could not save collected data to SQL Server.")
        print(f"Error during SQL save: {e}")

    print_summary(
        process_groups,
        processors,
        connections,
        bulletins
    )

    duration = (end_time - start_time).total_seconds()
    print()
    print(f"Total Collection Time (UTC): {duration:.2f} seconds")
    print()
    print("NiFi monitoring collection process completed.")

# ============================================================
# SCRIPT ENTRY POINT
# ============================================================
if __name__ == "__main__":
    main()