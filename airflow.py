import pyodbc
import datetime
from typing import List, Dict, Any, Optional, Set

# --- Các hàm và lớp từ đoạn code trước ---
# (Giả định các lớp AirflowManager và các hàm liên quan đã được định nghĩa ở đây)

# --- Lớp AirflowManager (tích hợp từ câu trả lời trước) ---
class AirflowManager:
    """
    Quản lý các tương tác với Airflow API, bao gồm xác thực,
    lấy danh sách DAG, lọc và kiểm tra trạng thái.
    """

    def __init__(self, airflow_url: str, username: str, password: str, timeout: int = 15):
        import requests
        from requests.auth import HTTPBasicAuth

        if not username or not password:
            raise ValueError("Username và password là bắt buộc để xác thực Airflow.")
        
        self.airflow_url = airflow_url.rstrip('/')
        self.auth = HTTPBasicAuth(username, password)
        self.timeout = timeout
        self.base_headers = {
            "Content-Type": "application/json",
            "Accept": "application/json"
        }
        print(f"Airflow Manager đã khởi tạo cho URL: {self.airflow_url}")

    def _call_api(
        self,
        endpoint: str,
        method: str = "GET",
        params: Optional[Dict[str, Any]] = None,
        json_payload: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        import requests
        from requests.auth import HTTPBasicAuth
        import json

        full_url = f"{self.airflow_url}{endpoint}"
        
        print(f"Đang gọi API: {method.upper()} {full_url}")
        if params:
            print(f"  Tham số: {params}")
        if json_payload:
            print(f"  Payload: {json.dumps(json_payload)}")

        try:
            response = requests.request(
                method=method,
                url=full_url,
                auth=self.auth,
                headers=self.base_headers,
                params=params,
                json=json_payload,
                timeout=self.timeout
            )
            response.raise_for_status() 

            if response.status_code == 204: 
                return {}

            return response.json()

        except requests.exceptions.Timeout:
            print(f"Lỗi: Yêu cầu gọi API '{full_url}' đã hết thời gian chờ ({self.timeout}s).")
            return None
        except requests.exceptions.RequestException as e:
            print(f"Lỗi khi gọi Airflow API '{full_url}': {e}")
            if e.response is not None:
                print(f"  Mã trạng thái: {e.response.status_code}")
                try:
                    error_detail = e.response.json()
                    print(f"  Chi tiết lỗi từ server: {error_detail}")
                except json.JSONDecodeError:
                    print(f"  Phản hồi không phải là JSON: {e.response.text[:200]}...")
            return None
        except json.JSONDecodeError:
            print(f"Lỗi: Không thể giải mã phản hồi JSON từ API '{full_url}'.")
            return None
        except Exception as e:
            print(f"Đã xảy ra lỗi không mong muốn khi gọi API '{full_url}': {e}")
            return None

    def get_all_active_dags(self, page_limit: int = 100) -> Optional[List[Dict[str, Any]]]:
        endpoint = "/api/v1/dags"
        all_dags: List[Dict[str, Any]] = []
        offset = 0
        
        print(f"\n--- Bắt đầu lấy TẤT CẢ DAGs đang hoạt động (limit mỗi trang: {page_limit}) ---")

        while True:
            params = {
                "limit": page_limit,
                "offset": offset,
                "only_active": "true"
            }
            
            page_data = self._call_api(endpoint, method="GET", params=params)
            
            if page_data is None:
                print(f"Lỗi khi lấy trang DAGs với offset {offset}. Dừng việc lấy DAGs.")
                return None

            if not isinstance(page_data.get("dags"), list):
                print(f"Phản hồi API không có định dạng mong đợi cho danh sách DAGs (thiếu key 'dags' hoặc không phải là list).")
                return None

            current_page_dags = page_data["dags"]
            
            if not current_page_dags:
                print("Không tìm thấy thêm DAGs nào hoặc trang trả về rỗng.")
                break
            
            all_dags.extend(current_page_dags)
            print(f"  Đã lấy {len(current_page_dags)} DAGs từ trang offset {offset}. Tổng cộng đã có: {len(all_dags)}")

            if len(current_page_dags) < page_limit:
                print("Đã đạt đến cuối danh sách DAG.")
                break

            offset += page_limit
        
        print(f"--- Hoàn tất lấy DAGs. Tổng cộng: {len(all_dags)} DAGs đang hoạt động. ---")
        return all_dags

    def filter_dags_by_owners(self, dags_list: List[Dict[str, Any]], target_owners: List[str]) -> List[Dict[str, Any]]:
        if not dags_list:
            print("Danh sách DAG để lọc rỗng.")
            return []
        
        filtered_dags: List[Dict[str, Any]] = []
        target_owners_set: Set[str] = set(target_owners)
        
        print(f"\n--- Bắt đầu lọc DAGs theo owners: {target_owners} ---")
        
        for dag in dags_list:
            dag_id = dag.get("dag_id", "N/A")
            dag_owners = dag.get("owners", [])
            
            if not isinstance(dag_owners, list):
                continue

            common_owners = target_owners_set.intersection(set(dag_owners))
            
            if common_owners:
                print(f"  -> Tìm thấy: DAG ID: '{dag_id}', Owners: {dag_owners}, Matching Owner(s): {list(common_owners)}")
                filtered_dags.append(dag)
                
        print(f"--- Kết thúc lọc. Tìm thấy {len(filtered_dags)} DAGs thỏa mãn. ---")
        return filtered_dags

    def get_dag_runs_status(self, dag_id: str, limit: int = 1) -> Optional[List[Dict[str, Any]]]:
        """
        Truy vấn các lần chạy (DAG Runs) và trạng thái của một DAG cụ thể.
        Trả về danh sách các DAG Runs, với limit = 1 để lấy lần chạy mới nhất.
        """
        if not dag_id:
            print("Lỗi: DAG ID là bắt buộc để lấy trạng thái chạy.")
            return None
            
        endpoint = f"/api/v1/dags/{dag_id}/dagRuns"
        params = {"limit": limit, "order_by": "-start_date"} # Lấy lần chạy gần nhất
        
        dag_runs_data = self._call_api(endpoint, method="GET", params=params)
        
        if dag_runs_data is None:
            print(f"Không thể lấy được trạng thái chạy cho DAG '{dag_id}'.")
            return None
        
        if not isinstance(dag_runs_data.get("dag_runs"), list):
            print(f"Phản hồi API cho DAG '{dag_id}' không có định dạng mong đợi (thiếu key 'dag_runs' hoặc không phải là list).")
            return [] 

        print(f"Đã lấy được {len(dag_runs_data['dag_runs'])} lần chạy gần nhất cho DAG '{dag_id}'.")
        return dag_runs_data["dag_runs"]

# --- Lớp DatabaseManager (tích hợp từ câu trả lời trước) ---
class DatabaseManager:
    def __init__(self, server: str, database: str, username: str, password: str, table_name: str = "Fact_IT_Airflow"):
        self.server = server
        self.database = database
        self.username = username
        self.password = password
        self.table_name = table_name
        self.connection = None
        self.cursor = None
        
        self.conn_str = (
            f'DRIVER={{ODBC Driver 17 for SQL Server}};' 
            f'SERVER={self.server};'
            f'DATABASE={self.database};'
            f'UID={self.username};'
            f'PWD={self.password};'
        )
        print(f"Database Manager đã khởi tạo cho DB: {self.database} trên server: {self.server}")

    def connect(self):
        if self.connection:
            print("Đã có kết nối tồn tại.")
            return
        try:
            print(f"Đang kết nối tới SQL Server: {self.server}...")
            self.connection = pyodbc.connect(self.conn_str)
            self.cursor = self.connection.cursor()
            print("Kết nối tới SQL Server thành công.")
        except pyodbc.Error as ex:
            sqlstate = ex.args[0]
            print(f"Lỗi kết nối tới SQL Server. SQLSTATE: {sqlstate}")
            print(f"Chi tiết lỗi: {ex}")
            self.connection = None
            self.cursor = None
            raise 

    def disconnect(self):
        if self.cursor:
            self.cursor.close()
            self.cursor = None
            print("Con trỏ database đã đóng.")
        if self.connection:
            self.connection.close()
            self.connection = None
            print("Kết nối tới SQL Server đã đóng.")

    def _execute_query(self, query: str, params: tuple = (), is_select: bool = False) -> Optional[List[Any]]:
        if not self.cursor:
            print("Lỗi: Chưa kết nối tới database.")
            return None

        try:
            print(f"Thực thi truy vấn: {query.strip()} với tham số: {params}")
            self.cursor.execute(query, params)
            
            if is_select:
                rows = self.cursor.fetchall()
                print(f"Truy vấn SELECT trả về {len(rows)} dòng.")
                return rows
            else:
                self.connection.commit() 
                print("Truy vấn (INSERT/UPDATE/DELETE) đã được commit.")
                return None
        except pyodbc.Error as ex:
            sqlstate = ex.args[0]
            print(f"Lỗi khi thực thi truy vấn SQL. SQLSTATE: {sqlstate}")
            print(f"Chi tiết lỗi: {ex}")
            try:
                self.connection.rollback() 
                print("Đã rollback transaction.")
            except pyodbc.Error as rb_ex:
                print(f"Lỗi khi rollback: {rb_ex}")
            return None
        except Exception as e:
            print(f"Đã xảy ra lỗi không mong muốn khi thực thi truy vấn: {e}")
            return None

    def check_and_insert_or_update_dag_run(self, dag_info: Dict[str, Any]):
        if not dag_info:
            print("Không có thông tin DAG để xử lý.")
            return

        dag_id = dag_info.get("dag_id")
        state = dag_info.get("state")
        start_date = dag_info.get("start_date")
        
        if not all([dag_id, state, start_date]):
            print(f"Thông tin DAG không đầy đủ: {dag_info}. Bỏ qua.")
            return

        if not isinstance(start_date, datetime.datetime):
            print(f"Lỗi: 'start_date' không phải là kiểu datetime: {type(start_date)}. Bỏ qua DAG '{dag_id}'.")
            return

        print(f"\nĐang xử lý DAG: '{dag_id}' với trạng thái '{state}' và ngày bắt đầu '{start_date.strftime('%Y-%m-%d %H:%M:%S')}'")

        select_query = f"""
        SELECT COUNT(*) 
        FROM {self.table_name} 
        WHERE DAGName = ?
        """
        result = self._execute_query(select_query, params=(dag_id,), is_select=True)

        if result is None:
            print(f"Không thể kiểm tra sự tồn tại của DAG '{dag_id}'.")
            return

        dag_exists = result[0][0] > 0

        if dag_exists:
            update_query = f"""
            UPDATE {self.table_name}
            SET Status = ?, StartDate = ?, Updatedate = ?
            WHERE DAGName = ?
            """
            current_update_time = datetime.datetime.now() 
            params = (state, start_date, current_update_time, dag_id)
            self._execute_query(update_query, params=params)
            print(f"Đã cập nhật DAG '{dag_id}' trong bảng '{self.table_name}'.")
        else:
            insert_query = f"""
            INSERT INTO {self.table_name} (DAGName, Status, StartDate, Updatedate)
            VALUES (?, ?, ?, ?)
            """
            current_update_time = datetime.datetime.now()
            params = (dag_id, state, start_date, current_update_time)
            self._execute_query(insert_query, params=params)
            print(f"Đã chèn mới DAG '{dag_id}' vào bảng '{self.table_name}'.")

# --- Hàm chính để thực thi quy trình ---
def process_filtered_airflow_jobs(db_manager: DatabaseManager, filtered_dag_objects: List[Dict[str, Any]]):
    """
    Lấy thông tin chạy của các DAG đã lọc và xử lý chúng trong database.

    Args:
        db_manager: Đối tượng DatabaseManager đã kết nối.
        filtered_dag_objects: Danh sách các dictionary DAG đã được lọc (mỗi dict chứa 'dag_id', v.v.).
    """
    if not db_manager.connection or not db_manager.cursor:
        print("Lỗi: Database manager chưa được kết nối.")
        return

    if not filtered_dag_objects:
        print("\n*** THÔNG BÁO: Không có DAG nào được lọc để xử lý. ***")
        return

    print(f"\n--- Bắt đầu xử lý {len(filtered_dag_objects)} DAG đã lọc ---")
    
    for dag_object in filtered_dag_objects:
        dag_id = dag_object.get("dag_id")
        
        if not dag_id:
            print("  -> Cảnh báo: Tìm thấy một đối tượng DAG không có 'dag_id'. Bỏ qua.")
            continue
            
        # Lấy thông tin lần chạy MỚI NHẤT của DAG này
        # Ta chỉ cần 1 lần chạy gần nhất cho mục đích cập nhật/insert
        latest_run_info_list = db_manager.airflow_manager.get_dag_runs_status(dag_id, limit=1)
        
        if latest_run_info_list and latest_run_info_list[0]: # Kiểm tra list không rỗng và phần tử đầu tiên tồn tại
            # Lấy thông tin của lần chạy đầu tiên (là lần chạy mới nhất do limit=1 và order_by)
            latest_run_data = latest_run_info_list[0] 
            
            # Chuẩn bị thông tin để đưa vào DB Manager
            # Đảm bảo start_date là kiểu datetime
            start_date_str = latest_run_data.get("start_date")
            try:
                start_date_dt = datetime.datetime.fromisoformat(start_date_str.replace('Z', '+00:00')) if start_date_str else None
            except (ValueError, TypeError):
                print(f"  -> Lỗi: Không thể chuyển đổi 'start_date' ('{start_date_str}') của DAG '{dag_id}' sang datetime. Bỏ qua.")
                continue

            dag_info_for_db = {
                "dag_id": dag_id,
                "state": latest_run_data.get("state", "unknown"),
                "start_date": start_date_dt
            }
            
            # Tiến hành kiểm tra và cập nhật/chèn vào DB
            db_manager.check_and_insert_or_update_dag_run(dag_info_for_db)
        else:
            print(f"  -> DAG '{dag_id}': Không tìm thấy thông tin lần chạy gần đây. Có thể DAG chưa từng chạy hoặc có lỗi API. Không có hành động DB nào được thực hiện.")
    
    print("--- Hoàn tất xử lý các DAG đã lọc ---")

# --- Hàm chính để điều phối ---
def main():
    """
    Hàm chính để điều phối việc lấy, lọc DAGs và xử lý database.
    """
    # --- Cấu hình Airflow ---
    AIRFLOW_URL = "https://airflow-prd-it.k8sprd-whq.k8s.wistron.com" 
    AIRFLOW_USERNAME = "V21070066" 
    AIRFLOW_PASSWORD = "ABCxyz!123456789" 
    OWNERS_TO_FIND = ['V21070066', 'V22070051', 'V22080140']

    # --- Cấu hình kết nối Database ---
    DB_SERVER = "10.69.22.51" 
    DB_DATABASE = "vnpowerbi"
    DB_USERNAME = "vnpowerbi"
    DB_PASSWORD = "WisPowbi@2024"
    
    db_manager = None
    airflow_manager = None

    try:
        # 1. Khởi tạo và kết nối Airflow Manager
        airflow_manager = AirflowManager(AIRFLOW_URL, AIRFLOW_USERNAME, AIRFLOW_PASSWORD)

        # 2. Lấy TẤT CẢ DAGs đang hoạt động
        all_dags_list = airflow_manager.get_all_active_dags()

        if all_dags_list is None:
            print("\n*** THÔNG BÁO: Không thể lấy danh sách DAGs từ Airflow. Vui lòng kiểm tra kết nối và cấu hình. ***")
            return 

        print(f"\n*** Đã lấy thành công thông tin của {len(all_dags_list)} DAGs đang hoạt động. ***")

        # 3. Lọc các DAG theo danh sách Owners
        filtered_dag_objects = airflow_manager.filter_dags_by_owners(all_dags_list, OWNERS_TO_FIND)
        
        if not filtered_dag_objects:
            print("\n*** THÔNG BÁO: Không tìm thấy DAG nào thuộc sở hữu của các user được chỉ định. ***")
            return # Thoát nếu không có DAG nào để xử lý

        print(f"\n*** Tìm thấy {len(filtered_dag_objects)} DAGs thuộc sở hữu của {OWNERS_TO_FIND}. ***")
        
        # 4. Khởi tạo và kết nối Database Manager
        db_manager = DatabaseManager(
            server=DB_SERVER,
            database=DB_DATABASE,
            username=DB_USERNAME,
            password=DB_PASSWORD
        )
        db_manager.connect()

        # *** Quan trọng: Gán AirflowManager cho DB Manager để có thể gọi lại get_dag_runs_status ***
        # Cách này hơi "hacky", một giải pháp tốt hơn có thể là truyền DAG_ID vào DB Manager
        # hoặc để DB Manager gọi lại AirflowManager thông qua tham số.
        # Tuy nhiên, với yêu cầu hiện tại, việc gán tạm thời cho phép gọi phương thức get_dag_runs_status
        db_manager.airflow_manager = airflow_manager # Gán tạm thời

        # 5. Xử lý các DAG đã lọc trong Database
        process_filtered_airflow_jobs(db_manager, filtered_dag_objects)

        print("\n*** Hoàn tất quá trình xử lý. ***")

    except ValueError as e:
        print(f"Lỗi cấu hình ban đầu: {e}")
    except pyodbc.Error as ex:
        print(f"\n*** LỖI KHI KẾT NỐI HOẶC THỰC THI TRUY VẤN DATABASE: {ex} ***")
    except Exception as e:
        print(f"\n*** ĐÃ XẢY RA LỖI KHÔNG MONG MUỐN: {e} ***")
    finally:
        # Đảm bảo đóng kết nối database ngay cả khi có lỗi
        if db_manager:
            db_manager.disconnect()

# --- Điểm bắt đầu thực thi chương trình ---
if __name__ == "__main__":
    main()