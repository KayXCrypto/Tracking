import requests
import time
from datetime import datetime
import json # Thêm thư viện json để xử lý dữ liệu trả về


# --- Cấu hình OpenSearch ---
OPENSEARCH_HOST = 'https://wvni40datap02.southeastasia.azure.wistron.com:9200'
OPENSEARCH_AUTH = ('adminuser', 'wvnWistron@2023') # Thay bằng username/password của bạn
VERIFY_SSL = False # Đặt là True nếu bạn có chứng chỉ SSL hợp lệ, False để bỏ qua lỗi SSL

# --- Cấu hình Database ---
# !!! QUAN TRỌNG: Thay thế các thông tin này bằng thông tin CSDL thực tế của bạn !!!
# Ví dụ cho PostgreSQL
DB_CONFIG = {
    'driver': '{ODBC Driver 17 for SQL Server}', # Ví dụ cho SQL Server
    'server': '10.69.22.51',
    'database': 'vnpowerbi',
    'username': 'vnpowerbi',
    'password': 'WisPowbi@2024',
}
DB_TYPE = 'sqlserver' # Hoặc 'sqlserver', 'mysql' để chọn cách kết nối

# --- Cấu hình Script ---
FETCH_INTERVAL_SECONDS = 300 # Lấy dữ liệu mỗi 5 phút (300 giây)

# --- Tên bảng và cột trong CSDL ---
# Giả định bảng có cấu trúc tương tự:
# CREATE TABLE Fact_IT_ES_Detail (
#     id SERIAL PRIMARY KEY,
#     index_name VARCHAR(255) NOT NULL,
#     docs_count BIGINT,
#     store_size_bytes BIGINT,
#     primary_store_size_bytes BIGINT,
#     replica_store_size_bytes BIGINT,
#     node_names TEXT, -- Lưu danh sách tên node, phân tách bằng dấu phẩy
#     updatedate TIMESTAMP DEFAULT CURRENT_TIMESTAMP
# );

# --- Hàm kết nối CSDL ---
def get_db_connection():
    """
    Thiết lập kết nối đến CSDL dựa trên cấu hình DB_CONFIG.
    Trả về đối tượng kết nối hoặc None nếu có lỗi.
    """
    conn = None
    try:
        if DB_TYPE == 'postgresql':
            import psycopg2
            conn = psycopg2.connect(**DB_CONFIG)
            print("INFO: Kết nối PostgreSQL thành công.")
        elif DB_TYPE == 'sqlserver':
            import pyodbc
            conn_str = (
                f"DRIVER={DB_CONFIG.get('driver', '{ODBC Driver 17 for SQL Server}')};"
                f"SERVER={DB_CONFIG['server']};"
                f"DATABASE={DB_CONFIG['database']};"
                f"UID={DB_CONFIG['username']};"
                f"PWD={DB_CONFIG['password']}"
            )
            conn = pyodbc.connect(conn_str)
            print("INFO: Kết nối SQL Server thành công.")

        else:
            print(f"ERROR: Loại CSDL '{DB_TYPE}' không được hỗ trợ.")
            return None
        return conn
    except ImportError as e:
        # Cố gắng đoán tên thư viện cần cài đặt
        lib_name = ""
        if DB_TYPE == 'postgresql': lib_name = "psycopg2"
        elif DB_TYPE == 'sqlserver': lib_name = "pyodbc"
        elif DB_TYPE == 'mysql': lib_name = "mysql-connector-python"
        print(f"ERROR: Không tìm thấy thư viện CSDL cho '{DB_TYPE}'. Vui lòng cài đặt: pip install {lib_name}")
        return None
    except Exception as e:
        print(f"ERROR: Lỗi khi kết nối CSDL ({DB_TYPE}): {e}")
        return None

# --- Hàm insert dữ liệu vào bảng ---
def insert_es_detail(conn, index_name, docs_count, store_size_bytes, pri_store_size_bytes, rep_store_size_bytes, node_names):
    """
    Insert một bản ghi vào bảng Fact_IT_ES_Detail.
    """
    cursor = None
    try:
        cursor = conn.cursor()
        
        # Chuyển đổi store_size sang định dạng số (bytes) nếu cần
        # Hàm này giả định store_size đã là số bytes. Nếu là chuỗi (ví dụ "1.2gb"), cần có hàm parse riêng.
        # Ví dụ parse đơn giản:
        def parse_size(size_str):
            if isinstance(size_str, (int, float)):
                return int(size_str)
            if not isinstance(size_str, str):
                return 0
            size_str = size_str.lower().strip()
            if size_str.endswith('tb'):
                return int(float(size_str[:-2]) * 1024**4)
            elif size_str.endswith('gb'):
                return int(float(size_str[:-2]) * 1024**3)
            elif size_str.endswith('mb'):
                return int(float(size_str[:-2]) * 1024**2)
            elif size_str.endswith('kb'):
                return int(float(size_str[:-2]) * 1024)
            elif size_str.endswith('b'):
                 return int(float(size_str[:-1]))
            else: # Giả định là bytes nếu không có đơn vị
                try:
                    return int(size_str)
                except ValueError:
                    return 0
        
        store_size_bytes = parse_size(store_size_bytes)
        pri_store_size_bytes = parse_size(pri_store_size_bytes)
        rep_store_size_bytes = parse_size(rep_store_size_bytes)

        sql = ""
        values = ()

        if DB_TYPE == 'postgresql':
            sql = """
                INSERT INTO Fact_IT_ES_Detail (index_name, docs_count, store_size,  updatedate, node)
                                VALUES (%s, %s, %s, %s, %s, %s, NOW())
            """
            values = (index_name, int(docs_count), store_size_bytes, pri_store_size_bytes, rep_store_size_bytes, node_names)
        elif DB_TYPE == 'sqlserver':
            sql = """
                INSERT INTO Fact_IT_ES_Detail (index_name, docs_count, store_size,  updatedate, node)
                VALUES (?, ?, ?,  GETDATE(),?)
            """
            values = (index_name, int(docs_count), store_size_bytes,  node_names)
        elif DB_TYPE == 'mysql':
             sql = """
                INSERT INTO Fact_IT_ES_Detail (index_name, docs_count, store_size_bytes, primary_store_size_bytes, replica_store_size_bytes, node_names, updatedate)
                VALUES (%s, %s, %s, %s, %s, %s, NOW())
            """
             values = (index_name, int(docs_count), store_size_bytes, pri_store_size_bytes, rep_store_size_bytes, node_names)

        cursor.execute(sql, values)
        conn.commit()
        # print(f"INFO: Đã insert: Index='{index_name}', Docs={docs_count}, Size={store_size_bytes}, Nodes='{node_names}'")
        return True
    except Exception as e:
        if conn:
            conn.rollback()
        print(f"ERROR: Lỗi khi insert dữ liệu cho index '{index_name}': {e}")
        return False
    finally:
        if cursor:
            cursor.close()

# --- Hàm lấy dữ liệu từ OpenSearch ---
def fetch_opensearch_data():
    """
    Lấy danh sách các indices và thông tin liên quan từ OpenSearch, bao gồm cả tên node.
    Trả về danh sách các dictionary chứa thông tin index hoặc None nếu có lỗi.
    """
    try:
        # Lấy thông tin index cơ bản
        indices_url = f'{OPENSEARCH_HOST}/_cat/indices?format=json&h=index,docs.count,status,store.size,pri.store.size,rep.store.size'
        
        headers = {
            'Content-Type': 'application/json'
        }
        
        session = requests.Session()
        session.auth = OPENSEARCH_AUTH
        session.verify = VERIFY_SSL 
        
        response = session.get(indices_url, headers=headers, timeout=15) # Tăng timeout một chút
        response.raise_for_status() 
        
        open_indices_data = response.json()

        # Lọc các index đang mở
        indices_data = [
            idx for idx in open_indices_data 
            if idx.get('status') == 'open' and idx.get('index') # Đảm bảo có index name
        ]

        if not indices_data:
            print("INFO: Không có index nào đang mở hoặc dữ liệu trả về trống.")
            return []

        # Lấy thông tin shards để xác định node
        # API này trả về chi tiết từng shard, bao gồm cả node mà shard đó đang chạy
        shards_url = f'{OPENSEARCH_HOST}/_cat/shards?format=json'
        shards_response = session.get(shards_url, headers=headers, timeout=15)
        shards_response.raise_for_status()
        shards_data = shards_response.json()

        # Xây dựng dictionary ánh xạ index -> danh sách node
        index_to_nodes = {}
        for shard_info in shards_data:
            index_name = shard_info.get('index')
            node_name = shard_info.get('node')
            if index_name and node_name:
                if index_name not in index_to_nodes:
                    index_to_nodes[index_name] = set() # Sử dụng set để tránh trùng lặp node
                index_to_nodes[index_name].add(node_name)
        
        # Chuyển đổi set thành chuỗi phân tách bằng dấu phẩy
        for index_name, nodes_set in index_to_nodes.items():
            index_to_nodes[index_name] = ",".join(sorted(list(nodes_set))) # Sắp xếp để đảm bảo thứ tự nhất quán

        # Gộp thông tin index và node
        final_data = []
        for idx in indices_data:
            index_name = idx.get('index')
            node_names = index_to_nodes.get(index_name, "N/A") # Gán "N/A" nếu không tìm thấy node
            
            # Thêm thông tin node vào dictionary của index
            idx['node_names'] = node_names
            final_data.append(idx)
            
        return final_data

    except requests.exceptions.SSLError as e:
        print(f"ERROR: Lỗi SSL khi kết nối OpenSearch. Nếu bạn đang dùng chứng chỉ tự ký, hãy đặt VERIFY_SSL = False. Chi tiết: {e}")
        return None
    except requests.exceptions.RequestException as e:
        print(f"ERROR: Lỗi khi gọi API OpenSearch: {e}")
        return None
    except Exception as e:
        print(f"ERROR: Lỗi không xác định khi lấy dữ liệu OpenSearch: {e}")
        return None

# --- Vòng lặp chính ---
def main_loop():
    """
    Vòng lặp chính để lấy dữ liệu và ghi vào CSDL.
    """
    print("--- Bắt đầu tiến trình ghi dữ liệu OpenSearch ---")
    conn = get_db_connection()
    
    if not conn:
        print("FATAL: Không thể thiết lập kết nối CSDL. Thoát chương trình.")
        return

    try:
        while True:
            print(f"\n[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Đang lấy dữ liệu từ OpenSearch...")
            indices_info = fetch_opensearch_data()

            if indices_info is None:
                print("Lấy dữ liệu từ OpenSearch thất bại.")
            elif not indices_info:
                print("Không tìm thấy index nào đang hoạt động hoặc dữ liệu trả về trống.")
            else:
                print(f"Lấy được thông tin của {len(indices_info)} index.")
                success_count = 0
                fail_count = 0
                for idx in indices_info:
                    index_name = idx.get('index')
                    docs_count = idx.get('docs.count')
                    store_size = idx.get('store.size')
                    pri_store_size = idx.get('pri.store.size')
                    rep_store_size = idx.get('rep.store.size')
                    node_names = idx.get('node_names', 'N/A') # Lấy tên node đã được xử lý

                    if index_name and docs_count is not None and store_size:
                        # Gọi hàm insert với các tham số mới
                        if insert_es_detail(conn, index_name, docs_count, store_size, pri_store_size, rep_store_size, node_names):
                            success_count += 1
                        else:
                            fail_count += 1
                    else:
                        print(f"WARNING: Thiếu dữ liệu bắt buộc cho một index, bỏ qua: {idx}")
                
                print(f"Hoàn thành batch: Insert thành công: {success_count}, Thất bại: {fail_count}.")

            print(f"Chờ {FETCH_INTERVAL_SECONDS} giây để lần lấy tiếp theo...")
            time.sleep(FETCH_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\n--- Tiến trình bị dừng bởi người dùng (Ctrl+C) ---")
    finally:
        if conn:
            conn.close()
            print("Đã đóng kết nối CSDL.")
        print("--- Kết thúc tiến trình ---")

if __name__ == "__main__":
    # Kiểm tra xem thư viện CSDL cần thiết đã được cài đặt chưa
    try:
        if DB_TYPE == 'postgresql':
            import psycopg2
        elif DB_TYPE == 'sqlserver':
            import pyodbc
    except ImportError as e:
        lib_name = ""
        if DB_TYPE == 'postgresql': lib_name = "psycopg2"
        elif DB_TYPE == 'sqlserver': lib_name = "pyodbc"
        elif DB_TYPE == 'mysql': lib_name = "mysql-connector-python"
        print(f"Lỗi: Bạn cần cài đặt thư viện CSDL '{lib_name}'. Sử dụng 'pip install {lib_name}' để cài đặt.")
        exit(1)
        
    main_loop()