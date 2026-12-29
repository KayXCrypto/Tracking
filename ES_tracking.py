import requests
import pyodbc
from datetime import datetime

# --- Cấu hình API ---
url = 'http://10.20.98.37:9001/nodes'
headers = {"content-type": "application/json;charset=UTF-8"}
payload = {"host": "WVNOPENSEARCH"}

# --- Cấu hình kết nối CSDL ---
# Thay thế chuỗi kết nối này bằng thông tin CSDL thực tế của bạn
# Ví dụ cho SQL Server:
cnxn_str = (
    r'DRIVER={ODBC Driver 17 for SQL Server};'
    r'SERVER=10.69.22.51;'
    r'DATABASE=vnpowerbi;'
    r'UID=vnpowerbi;'
    r'PWD=WisPowbi@2024;'
)


# --- GIẢ ĐỊNH: Bạn cần thay thế dòng dưới đây bằng chuỗi kết nối thực tế của bạn ---
table_name = "Fact_IT_ES"

def bytes_to_gib(byte_value):
    """Chuyển đổi giá trị từ Byte sang GiB."""
    if byte_value is None:
        return None
    try:
        # 1 GiB = 1024 MiB = 1024 * 1024 KiB = 1024 * 1024 * 1024 Bytes
        return float(byte_value) / (1024 * 1024 * 1024)
    except (TypeError, ValueError):
        print(f"Lỗi: Không thể chuyển đổi giá trị {byte_value} sang số nguyên hoặc float.")
        return None

def fetch_and_insert_data():
    """
    Lấy dữ liệu từ API và chèn vào bảng cơ sở dữ liệu.
    """
    try:
        # 1. Lấy dữ liệu từ API
        response = requests.post(url, headers=headers, json=payload, timeout=10) # Thêm timeout
        response.raise_for_status()  # Ném ngoại lệ cho các mã trạng thái lỗi (4xx hoặc 5xx)
        data = response.json()

        if data.get('status') != 200 or not data.get('body'):
            print(f"Lỗi: API trả về trạng thái không mong muốn hoặc không có dữ liệu.")
            print(f"Phản hồi API: {data}")
            return

        nodes_data = data['body']

        # 2. Kết nối đến CSDL và chuẩn bị câu lệnh INSERT
        cnxn = pyodbc.connect(cnxn_str)
        cursor = cnxn.cursor()

        # Chuẩn bị câu lệnh INSERT. Lưu ý:
        # - Sử dụng placeholder (?) để tránh lỗi injection và xử lý kiểu dữ liệu.
        # - Cần định dạng lại heap_max và heap_used thành số.
        # - CPU load có thể cần xử lý nếu là chuỗi.
        sql_insert = f"""
            INSERT INTO {table_name} (node_name, host_ip, heap_max, heap_used, disk_total, disk_avaiable, process_cpu_percent, updatedate)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """

        # Lấy thời gian hiện tại để chèn vào cột updatedate
        current_datetime = datetime.now()

        # 3. Duyệt qua từng node và thực hiện INSERT
        for node in nodes_data:
            try:
                # Trích xuất và định dạng dữ liệu
                node_name = node.get('name')
                host_ip = node.get('host')

                # Xử lý heap
                heap_max_str = node.get('heap', {}).get('max', '0gb')
                heap_used_str = node.get('heap', {}).get('used', '0gb')

                # Chuyển đổi '16gb' thành float (ví dụ: 16.0)
                heap_max = float(heap_max_str.replace('gb', '').strip()) if 'gb' in heap_max_str else 0.0
                heap_used = float(heap_used_str.replace('gb', '').strip()) if 'gb' in heap_used_str else 0.0

                # Trích xuất dữ liệu disk
                disk_total = node.get('disk', {}).get('total')
                disk_total = bytes_to_gib(disk_total) if disk_total is not None else None
                disk_available = node.get('disk', {}).get('available')
                disk_available = bytes_to_gib(disk_available) if disk_available is not None else None

                # Trích xuất dữ liệu CPU
                process_cpu = node.get('cpu', {}).get('process')
                # Nếu load là chuỗi, bạn có thể cần parse nó. Ở đây giả định nó là số.
                # cpu_load = float(node.get('cpu', {}).get('load')) if node.get('cpu', {}).get('load') is not None else None

                # Thực thi câu lệnh INSERT
                cursor.execute(sql_insert,
                               node_name,
                               host_ip,
                               heap_max,
                               heap_used,
                               disk_total,
                               disk_available,
                               process_cpu,
                               current_datetime)

            except Exception as e:
                print(f"Lỗi khi xử lý node {node.get('name', 'N/A')}: {e}")
                # Bạn có thể chọn rollback toàn bộ giao dịch ở đây hoặc tiếp tục

        # Lưu các thay đổi vào CSDL
        cnxn.commit()
        print(f"Đã chèn thành công {len(nodes_data)} bản ghi vào bảng {table_name}.")

    except requests.exceptions.RequestException as req_err:
        print(f"Lỗi kết nối API: {req_err}")
    except pyodbc.Error as db_err:
        print(f"Lỗi cơ sở dữ liệu: {db_err}")
        if 'cnxn' in locals() and cnxn:
            cnxn.rollback() # Hoàn tác giao dịch nếu có lỗi CSDL
    except Exception as e:
        print(f"Lỗi không xác định: {e}")
    finally:
        # Đảm bảo đóng kết nối CSDL
        if 'cursor' in locals() and cursor:
            cursor.close()
        if 'cnxn' in locals() and cnxn:
            cnxn.close()
            print("Đã đóng kết nối CSDL.")

# Gọi hàm để thực thi
if __name__ == "__main__":
    fetch_and_insert_data()