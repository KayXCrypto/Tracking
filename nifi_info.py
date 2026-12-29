# -*- coding: utf-8 -*-

import os
import paramiko
import pyodbc


# =========================
# Linux SSH Configuration
# =========================
SERVER_HOSTNAME = "10.69.240.32"
SSH_PORT = 22
SSH_USERNAME = "nifi"
SSH_PASSWORD = "nifiadmin"

REMOTE_FILE_PATH = "/armstrong/server_resource.txt"

LOCAL_SAVE_DIR = r"D:\BK\PBI\System_I40_Tracking\nifi_resource"
LOCAL_FILE_PATH = os.path.join(
    LOCAL_SAVE_DIR,
    os.path.basename(REMOTE_FILE_PATH)
)

# =========================
# SQL Server Configuration
# =========================
SQL_SERVER_NAME = "10.69.22.51"
SQL_DATABASE_NAME = "vnpowerbi"
SQL_USERNAME = "vnpowerbi"
SQL_PASSWORD = "WisPowbi@2024"


def download_file_from_linux():
    """Tải file từ Linux server"""

    ssh_client = None
    sftp_client = None

    try:
        if not os.path.exists(LOCAL_SAVE_DIR):
            os.makedirs(LOCAL_SAVE_DIR)

        ssh_client = paramiko.SSHClient()
        ssh_client.set_missing_host_key_policy(
            paramiko.AutoAddPolicy()
        )

        print(
            f"Connecting {SSH_USERNAME}@{SERVER_HOSTNAME}:{SSH_PORT} ..."
        )

        ssh_client.connect(
            hostname=SERVER_HOSTNAME,
            port=SSH_PORT,
            username=SSH_USERNAME,
            password=SSH_PASSWORD
        )

        sftp_client = ssh_client.open_sftp()

        print(f"Downloading {REMOTE_FILE_PATH} ...")

        sftp_client.get(
            REMOTE_FILE_PATH,
            LOCAL_FILE_PATH
        )

        print(f"Downloaded: {LOCAL_FILE_PATH}")

        return True

    except Exception as e:
        print(f"Download failed: {e}")
        return False

    finally:
        if sftp_client:
            sftp_client.close()

        if ssh_client:
            ssh_client.close()


def parse_server_file(filepath):
    """
    Đọc file server_resource.txt

    Ví dụ:
    Hostname: vnarmnifip01
    CPU Usage: 12%
    Memory: 43GB / 125GB (35%)
    Disk (/): 32G / 44G (73%)
    """

    try:
        hostname_line = ""
        cpu_line = ""
        memory_line = ""
        disk_line = ""

        with open(filepath, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()

                if line.startswith("Hostname:"):
                    hostname_line = line

                elif line.startswith("CPU Usage:"):
                    cpu_line = line

                elif line.startswith("Memory:"):
                    memory_line = line

                elif line.startswith("Disk"):
                    disk_line = line

        data = {}

        # Hostname
        data["hostname"] = hostname_line.split(":")[1].strip()

        # CPU
        cpu_value = cpu_line.split(":")[1].strip()
        data["cpu_usage"] = float(
            cpu_value.replace("%", "")
        )

        # Memory
        memory_text = memory_line.split(":")[1].strip()

        memory_percent = (
            memory_text.split("(")[1]
            .replace("%)", "")
            .replace(")", "")
            .strip()
        )

        memory_main = memory_text.split("(")[0].strip()

        mem_used = memory_main.split("/")[0] \
            .replace("GB", "") \
            .replace("G", "") \
            .strip()

        mem_total = memory_main.split("/")[1] \
            .replace("GB", "") \
            .replace("G", "") \
            .strip()

        data["memory_used_gb"] = float(mem_used)
        data["memory_total_gb"] = float(mem_total)
        data["memory_percent"] = float(memory_percent)

        # Disk
        disk_percent = (
        disk_line.rsplit("(", 1)[1]
        .replace("%)", "")
        .replace(")", "")
        .strip()
    )

        data["disk_used_percent"] = float(disk_percent)

        data["disk_used_percent"] = float(
            disk_percent
        )

        return data

    except Exception as e:
        print(f"Parse failed: {e}")
        return None


def insert_data_to_sql_server(data):
    """Insert dữ liệu vào SQL Server"""

    conn = None
    cursor = None

    try:

        conn_str = (
            "DRIVER={ODBC Driver 17 for SQL Server};"
            f"SERVER={SQL_SERVER_NAME};"
            f"DATABASE={SQL_DATABASE_NAME};"
            f"UID={SQL_USERNAME};"
            f"PWD={SQL_PASSWORD};"
        )

        conn = pyodbc.connect(conn_str)
        cursor = conn.cursor()

        sql = """
        INSERT INTO Fact_IT_Nifi_Resource
        (
            hostname,
            cpu_usage,
            memory_used_gb,
            memory_total_gb,
            memory_percent,
            disk_used_percent
        )
        VALUES
        (
            ?, ?, ?, ?, ?, ?
        )
        """

        cursor.execute(
            sql,
            (
                data["hostname"],
                data["cpu_usage"],
                data["memory_used_gb"],
                data["memory_total_gb"],
                data["memory_percent"],
                data["disk_used_percent"]
            )
        )

        conn.commit()

        print("Insert success")

    except Exception as e:
        print(f"SQL Error: {e}")

        if conn:
            conn.rollback()

    finally:

        if cursor:
            cursor.close()

        if conn:
            conn.close()


def main():

    print("===== START =====")

    # 1. Download file
    if not download_file_from_linux():
        return

    # 2. Parse file
    data = parse_server_file(LOCAL_FILE_PATH)

    if not data:
        print("No valid data parsed")
        return

    print("Parsed Data:")
    print(data)

    # 3. Insert SQL Server
    insert_data_to_sql_server(data)

    print("===== FINISH =====")


if __name__ == "__main__":
    main()