import requests
from requests.auth import HTTPBasicAuth
import json
from datetime import datetime
import pyodbc 

def get_harbor_project_data(username, password, project_id=6):
    """
    Lấy thông tin tóm tắt của một dự án từ Harbor API sử dụng Basic Authentication,
    bao gồm cả thông tin về quota.

    Args:
        username (str): Tên người dùng Harbor.
        password (str): Mật khẩu Harbor.
        project_id (int): ID của dự án cần lấy thông tin. Mặc định là 6.

    Returns:
        dict: Dữ liệu JSON chứa thông tin tóm tắt và quota dự án nếu thành công,
              None nếu có lỗi.
    """
    base_url = "https://harbor.southeastasia.azure.wistron.com"
    # Endpoint này cung cấp cả thông tin summary và quota
    endpoint = f"/api/v2.0/projects/{project_id}/summary"
    url = base_url + endpoint

    try:
        response = requests.get(url, auth=HTTPBasicAuth(username, password))

        # Kiểm tra xem request có thành công không (status code 2xx)
        response.raise_for_status()

        return response.json()

    except requests.exceptions.RequestException as e:
        print(f"Lỗi xảy ra khi gọi Harbor API: {e}")
        return None
    except json.JSONDecodeError:
        print("Lỗi: Không thể giải mã phản hồi JSON từ API.")
        return None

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

def transform_harbor_data_for_fact(harbor_data, project_name):
    """
    Chuyển đổi dữ liệu từ Harbor API thành định dạng phù hợp để ghi vào bảng Fact_IT_Harbor.

    Args:
        harbor_data (dict): Dữ liệu trả về từ hàm get_harbor_project_data.
        project_name (str): Tên của dự án.

    Returns:
        dict: Dữ liệu đã được chuyển đổi với các khóa 'project_name', 'quota_hard',
              'quota_used', 'repo_count', 'updatedate'.
              Trả về None nếu dữ liệu đầu vào không hợp lệ.
    """
    if not harbor_data:
        return None

    try:
        # Harbordata sẽ chứa cả thông tin summary và quota trong cùng một response
        # với endpoint /api/v2.0/projects/{project_id}
        quota_used = harbor_data.get('quota', {}).get('used').get('storage', 0)
        quota_hard = harbor_data.get('quota', {}).get('hard').get('storage', 0)
        repo_count = harbor_data.get('repo_count')

        # Kiểm tra xem các giá trị có tồn tại không
        if quota_used is None or quota_hard is None or repo_count is None:
            print("Cảnh báo: Thiếu dữ liệu quota hoặc repo_count trong phản hồi API.")
            return None

        return {
            "project_name": project_name,
            "quota_hard": bytes_to_gib(quota_hard),
            "quota_used": bytes_to_gib(quota_used),
            "repo_count": int(repo_count) if repo_count is not None else 0,
            "updatedate": datetime.now()
        }
    except (TypeError, ValueError) as e:
        print(f"Lỗi khi chuyển đổi dữ liệu Harbor: {e}")
        return None


if __name__ == '__main__':
    # Thay thế bằng thông tin đăng nhập Harbor của bạn
    harbor_username = "V21070066"
    harbor_password = "ABCxyz!123456789"
    project_to_fetch_id = 6 # Hoặc bất kỳ ID dự án nào bạn muốn
    project_name_to_process = 'k8sprdwihi40' # Tên dự án tương ứng

    # Lấy dữ liệu thô từ Harbor API
    raw_harbor_data = get_harbor_project_data(harbor_username, harbor_password, project_to_fetch_id)

    if raw_harbor_data:
        print(f"Dữ liệu thô từ Harbor API:{raw_harbor_data}")
        print(json.dumps(raw_harbor_data, indent=4))
        print("-" * 30)

        # Chuyển đổi dữ liệu sang định dạng cho bảng Fact_IT_Harbor
        transformed_data = transform_harbor_data_for_fact(raw_harbor_data, project_name_to_process)
        print(f"Transfor data : {transformed_data}")

        if transformed_data:
            print("Dữ liệu đã chuyển đổi cho bảng Fact_IT_Harbor:")
            print(f"Project Name: {transformed_data['project_name']}")
            print(f"Quota Hard: {transformed_data['quota_hard']}")
            print(f"Quota Used: {transformed_data['quota_used']}")
            print(f"Repo Count: {transformed_data['repo_count']}")
            print(f"Update Date: {transformed_data['updatedate']}")

            # TẠI ĐÂY: Bạn sẽ thêm code để ghi dữ liệu 'transformed_data' vào bảng Fact_IT_Harbor
            # Ví dụ:
            # import pyodbc # hoặc thư viện kết nối DB khác
            conn = pyodbc.connect('DRIVER={ODBC Driver 17 for SQL Server};SERVER=10.69.22.51;DATABASE=vnpowerbi;UID=vnpowerbi;PWD=WisPowbi@2024')
            cursor = conn.cursor()
            cursor.execute("INSERT INTO Fact_IT_Harbor (project_name, quota_hard, quota_used, repo_count, updatedate) VALUES (?, ?, ?, ?, ?)",
                           transformed_data['project_name'],
                           transformed_data['quota_hard'],
                           transformed_data['quota_used'],
                           transformed_data['repo_count'],
                           transformed_data['updatedate'])
            conn.commit()
            print("\nDữ liệu đã được ghi vào bảng Fact_IT_Harbor.")

        else:
            print("Không thể chuyển đổi dữ liệu Harbor sang định dạng bảng Fact_IT_Harbor.")
    else:
        print("Không lấy được thông tin dự án từ Harbor.")
