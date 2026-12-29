#!/usr/bin/env python3
"""
Lấy thông tin cluster AKS (giống dashboard Rancher) qua Grafana datasource proxy.

File .env:
  PROMETHEUS_URL=https://<grafana-domain>/api/datasources/proxy/uid/<datasource-uid>
  PROMETHEUS_BEARER_TOKEN=glsa_xxx
  PROMETHEUS_TIMEOUT_MS=15000
  PROMETHEUS_INSECURE_SKIP_TLS_VERIFY=true

Cài đặt:  pip install requests python-dotenv
Chạy:     python aks_tracking.py          (in bảng)
          python aks_tracking.py --json   (in JSON)
"""

import os
import sys
import json
from datetime import datetime

import requests

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    print("[!] Chưa cài python-dotenv, chỉ đọc biến môi trường hệ thống", file=sys.stderr)

# ----------------------------------------------------------------------------
# Cấu hình
# ----------------------------------------------------------------------------
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "").rstrip("/")
BEARER_TOKEN = os.getenv("PROMETHEUS_BEARER_TOKEN", "")
TIMEOUT = int(os.getenv("PROMETHEUS_TIMEOUT_MS", "15000")) / 1000
SKIP_TLS = os.getenv("PROMETHEUS_INSECURE_SKIP_TLS_VERIFY", "false").lower() == "true"

if SKIP_TLS:
    import urllib3

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

SESSION = requests.Session()
SESSION.verify = not SKIP_TLS
SESSION.headers.update({"Authorization": f"Bearer {BEARER_TOKEN}"})

GIB = 1024**3
ACTIVE_PODS = 'kube_pod_status_phase{phase=~"Pending|Running"} == 1'


# ----------------------------------------------------------------------------
# Helpers query Prometheus
# ----------------------------------------------------------------------------
def prom_query(promql):
    resp = SESSION.get(
        f"{PROMETHEUS_URL}/api/v1/query",
        params={"query": promql},
        timeout=TIMEOUT,
    )
    resp.raise_for_status()
    data = resp.json()
    if data.get("status") != "success":
        raise RuntimeError(f"Query lỗi: {promql} -> {data}")
    return data["data"]["result"]


def scalar(promql):
    """Trả về 1 giá trị số, hoặc None nếu metric không tồn tại."""
    try:
        result = prom_query(promql)
    except (requests.HTTPError, RuntimeError):
        return None
    return float(result[0]["value"][1]) if result else None


def pct(used, total):
    return round(used / total * 100, 2) if used is not None and total else None


def rnd(v, n=2):
    return round(v, n) if v is not None else None


# ----------------------------------------------------------------------------
# Thông tin chung: provider, version, arch
# ----------------------------------------------------------------------------
def get_general_info():
    info = {"provider": None, "version": None, "architecture": None}

    nodes = prom_query("kube_node_info")

    # Provider: suy ra từ provider_id (azure:///... -> AKS)
    provider_map = {"azure": "AKS", "aws": "EKS", "gce": "GKE"}
    if nodes:
        pid = nodes[0]["metric"].get("provider_id", "")
        prefix = pid.split(":")[0] if pid else ""
        info["provider"] = provider_map.get(prefix, prefix or None)

    # Version: ưu tiên API server, fallback kubelet_version
    try:
        r = prom_query("max by (git_version) (kubernetes_build_info)")
        if r:
            info["version"] = r[0]["metric"].get("git_version")
    except (requests.HTTPError, RuntimeError):
        pass
    if not info["version"] and nodes:
        info["version"] = max(n["metric"].get("kubelet_version", "") for n in nodes)

    # Architecture: node_uname_info{machine="x86_64"} -> amd64
    arch_map = {"x86_64": "amd64", "aarch64": "arm64"}
    try:
        r = prom_query("max by (machine) (node_uname_info)")
        if r:
            m = r[0]["metric"].get("machine", "")
            info["architecture"] = arch_map.get(m, m)
    except (requests.HTTPError, RuntimeError):
        pass

    return info


# ----------------------------------------------------------------------------
# Capacity: Pods / CPU / Memory
# ----------------------------------------------------------------------------
def get_capacity():
    # Cảnh báo nếu metric node bị trùng series (nhiều replica/job cùng expose)
    dup = scalar('max(count by (node) (kube_node_status_allocatable{resource="cpu"}))')
    if dup and dup > 1:
        print(
            f"[!] kube_node_status_allocatable có {int(dup)} series/node "
            "-> đã khử trùng bằng max by (node)",
            file=sys.stderr,
        )

    def node_sum(sel):
        # max by (node) để mỗi node chỉ tính 1 lần dù có series trùng
        return scalar(f"sum(max by (node) ({sel}))")

    def requests(resource):
        # requests của pod đang Pending/Running, khử trùng theo container
        return scalar(
            "sum(max by (namespace,pod,container) "
            f'(kube_pod_container_resource_requests{{resource="{resource}"}}) '
            f"* on(namespace,pod) group_left() ({ACTIVE_PODS}))"
        )

    def first(*queries):
        for q in queries:
            v = scalar(q)
            if v is not None:
                return v
        return None

    # --- Pods ---
    pods_used = scalar('sum(kube_pod_status_phase{phase=~"Pending|Running"})')
    pods_cap = node_sum('kube_node_status_allocatable{resource="pods"}')

    # --- CPU ---
    cpu_reserved = requests("cpu")
    cpu_allocatable = node_sum('kube_node_status_allocatable{resource="cpu"}')
    cpu_capacity = node_sum('kube_node_status_capacity{resource="cpu"}')
    # Rancher lấy "Used" từ metrics-server (kubelet) -> dùng cAdvisor root cgroup cho gần nhất
    cpu_used = first(
        'sum(max by (instance) (rate(container_cpu_usage_seconds_total{id="/"}[1d])))',
        'sum(max by (instance,cpu,mode) (rate(node_cpu_seconds_total{mode!="idle"}[1d])))',
    )

    # --- Memory (GiB) ---
    mem_reserved = requests("memory")
    mem_allocatable = node_sum('kube_node_status_allocatable{resource="memory"}')
    mem_capacity = node_sum('kube_node_status_capacity{resource="memory"}')
    # working set (giống metrics-server), fallback node-exporter
    mem_used = first(
        'sum(max by (instance) (container_memory_working_set_bytes{id="/"}))',
        "sum(max by (instance) (node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes))",
    )

    def gib(v):
        return rnd(v / GIB) if v is not None else None

    return {
        "pods": {
            "used": int(pods_used) if pods_used is not None else None,
            "capacity": int(pods_cap) if pods_cap is not None else None,
            "used_percent": pct(pods_used, pods_cap),
        },
        "cpu": {
            "reserved_cores": rnd(cpu_reserved),
            "allocatable_cores": rnd(cpu_allocatable, 1),
            "reserved_percent": pct(cpu_reserved, cpu_allocatable),
            "used_cores": rnd(cpu_used),
            "capacity_cores": rnd(cpu_capacity, 1),
            "used_percent": pct(cpu_used, cpu_capacity),
        },
        "memory": {
            "reserved_gib": gib(mem_reserved),
            "allocatable_gib": gib(mem_allocatable),
            "reserved_percent": pct(mem_reserved, mem_allocatable),
            "used_gib": gib(mem_used),
            "capacity_gib": gib(mem_capacity),
            "used_percent": pct(mem_used, mem_capacity),
        },
    }


# ----------------------------------------------------------------------------
# Trạng thái component Rancher (Cattle / Fleet)
# ----------------------------------------------------------------------------
def workload_ready(namespace, name):
    """True/False nếu workload đủ replica sẵn sàng, None nếu không có metric."""
    for avail_m, spec_m, key in (
        ("kube_deployment_status_replicas_available", "kube_deployment_spec_replicas", "deployment"),
        ("kube_statefulset_status_replicas_ready", "kube_statefulset_replicas", "statefulset"),
    ):
        sel = f'{{namespace="{namespace}",{key}="{name}"}}'
        avail = scalar(f"sum({avail_m}{sel})")
        spec = scalar(f"sum({spec_m}{sel})")
        if spec is not None:
            return bool(spec > 0 and avail is not None and avail >= spec)
    return None


def get_components():
    # Etcd / Scheduler / Controller Manager do Azure quản lý trên AKS
    # nên không có trong Prometheus -> chỉ kiểm tra Cattle và Fleet.
    return {
        "cattle": workload_ready("cattle-system", "cattle-cluster-agent"),
        "fleet": workload_ready("cattle-fleet-system", "fleet-agent"),
    }


# ----------------------------------------------------------------------------
# Tổng hợp
# ----------------------------------------------------------------------------
def get_cluster_info():
    nodes = scalar("count(kube_node_info)")
    deployments = scalar("count(kube_deployment_created)")
    return {
        **get_general_info(),
        "nodes": int(nodes) if nodes is not None else None,
        "deployments": int(deployments) if deployments is not None else None,
        "capacity": get_capacity(),
        "components": get_components(),
    }


def print_report(info):
    c = info["capacity"]
    p, cpu, mem = c["pods"], c["cpu"], c["memory"]
    mark = {True: "OK", False: "FAIL", None: "N/A"}

    print("=" * 60)
    print(f" {info['provider']}   {info['version']}   {info['architecture']}")
    print("=" * 60)
    print(f" Nodes        : {info['nodes']}")
    print(f" Deployments  : {info['deployments']}")
    print("\n Capacity")
    print(f"  Pods   Used     {p['used']} / {p['capacity']}   ({p['used_percent']}%)")
    print(
        f"  CPU    Reserved {cpu['reserved_cores']} / {cpu['allocatable_cores']} cores"
        f"   ({cpu['reserved_percent']}%)"
    )
    print(
        f"         Used     {cpu['used_cores']} / {cpu['capacity_cores']} cores"
        f"   ({cpu['used_percent']}%)"
    )
    print(
        f"  Memory Reserved {mem['reserved_gib']} / {mem['allocatable_gib']} GiB"
        f"   ({mem['reserved_percent']}%)"
    )
    print(
        f"         Used     {mem['used_gib']} / {mem['capacity_gib']} GiB"
        f"   ({mem['used_percent']}%)"
    )
    print("\n Components")
    for name, ok in info["components"].items():
        print(f"  {name.capitalize():<8}: {mark[ok]}")


def print_debug():
    """In nhiều cách tính khác nhau để tìm công thức khớp với số trên Rancher."""

    def req(resource, phases=None):
        base = f'max by (namespace,pod,container) (kube_pod_container_resource_requests{{resource="{resource}"}})'
        if phases is None:
            return f"sum({base})"
        flt = f'(max by (namespace,pod) (kube_pod_status_phase{{phase=~"{phases}"}} == 1))'
        return f"sum({base} * on(namespace,pod) group_left() {flt})"

    groups = [
        (
            "CPU Reserved (cores)  - Rancher: 49.41",
            "cores",
            [
                ("pod Pending|Running (đang dùng)", req("cpu", "Pending|Running")),
                ("pod Pending|Running|Unknown", req("cpu", "Pending|Running|Unknown")),
                ("tất cả pod, không lọc phase", req("cpu")),
                ("overhead của pod (cộng thêm)", "sum(max by (namespace,pod) (kube_pod_overhead_cpu_cores))"),
            ],
        ),
        (
            "Memory Reserved (GiB) - Rancher: 85",
            "gib",
            [
                ("pod Pending|Running (đang dùng)", req("memory", "Pending|Running")),
                ("pod Pending|Running|Unknown", req("memory", "Pending|Running|Unknown")),
                ("tất cả pod, không lọc phase", req("memory")),
                ("overhead của pod (cộng thêm)", "sum(max by (namespace,pod) (kube_pod_overhead_memory_bytes))"),
            ],
        ),
        (
            "CPU Used (cores)      - Rancher: 13.78",
            "cores",
            [
                ("cAdvisor root cgroup, rate 1d", 'sum(max by (instance) (rate(container_cpu_usage_seconds_total{id="/"}[1d])))'),
                ("cAdvisor root cgroup, rate 1m", 'sum(max by (instance) (rate(container_cpu_usage_seconds_total{id="/"}[1m])))'),
                ("kubelet /metrics/resource (nguồn metrics-server)", "sum(max by (instance) (rate(node_cpu_usage_seconds_total[2m])))"),
                ("node-exporter non-idle, rate 1d", 'sum(max by (instance,cpu,mode) (rate(node_cpu_seconds_total{mode!="idle"}[1d])))'),
                ("node-exporter user+system+nice (giống cgroup)", 'sum(max by (instance,cpu,mode) (rate(node_cpu_seconds_total{mode=~"user|system|nice"}[1d])))'),
                ("cAdvisor tổng container (như kubectl top pods)", 'sum(max by (node,namespace,pod,container) (rate(container_cpu_usage_seconds_total{container!="",pod!=""}[1d])))'),
            ],
        ),
        (
            "Memory Used (GiB)     - Rancher: 128",
            "gib",
            [
                ("cAdvisor working set", 'sum(max by (instance) (container_memory_working_set_bytes{id="/"}))'),
                ("cAdvisor usage (gồm page cache)", 'sum(max by (instance) (container_memory_usage_bytes{id="/"}))'),
                ("kubelet node_memory_working_set_bytes", "sum(max by (instance) (node_memory_working_set_bytes))"),
                ("node-exporter Total - Available", "sum(max by (instance) (node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes))"),
                ("node-exporter Total - Free", "sum(max by (instance) (node_memory_MemTotal_bytes - node_memory_MemFree_bytes))"),
                ("node-exporter Total - Free - Inactive(file)", "sum(max by (instance) (node_memory_MemTotal_bytes - node_memory_MemFree_bytes - node_memory_Inactive_file_bytes))"),
                ("cAdvisor /kubepods.slice working set", 'sum(max by (instance) (container_memory_working_set_bytes{id="/kubepods.slice"}))'),
                ("cAdvisor tổng container working set", 'sum(max by (node,namespace,pod,container) (container_memory_working_set_bytes{container!="",pod!=""}))'),
            ],
        ),
    ]

    for title, kind, items in groups:
        print(f"\n{title}")
        for label, promql in items:
            v = scalar(promql)
            if v is None:
                text = "N/A (không có metric)"
            elif kind == "gib":
                text = f"{v / GIB:.2f} GiB"
            else:
                text = f"{v:.2f} cores"
            print(f"  {label:<50} {text}")


SQL_TABLE = os.getenv("SQL_TABLE", "dbo.Fact_IT_T40_Aks")


def flatten(info):
    """Tách info thành các dòng (metric, value) để đưa vào bảng SQL."""
    p = info["capacity"]["pods"]
    cpu = info["capacity"]["cpu"]
    mem = info["capacity"]["memory"]
    return [
        ("Nodes", info["nodes"]),
        ("Deployments", info["deployments"]),
        ("Pods Used", p["used"]),
        ("Pods Total", p["capacity"]),
        ("CPU Reserved", cpu["reserved_cores"]),
        ("CPU Allocatable", cpu["allocatable_cores"]),
        ("CPU Used", cpu["used_cores"]),
        ("CPU Total", cpu["capacity_cores"]),
        ("Memory Reserved", mem["reserved_gib"]),
        ("Memory Allocatable", mem["allocatable_gib"]),
        ("Memory Used", mem["used_gib"]),
        ("Memory Total", mem["capacity_gib"]),
    ]


def build_insert_sql(rows, ts):
    """T-SQL INSERT: mỗi lần chạy thêm 12 dòng mới, cùng một giá trị updatedate.

    Không truyền cột id -> cần id là IDENTITY (tự tăng).
    Định dạng thời gian YYYY-MM-DDTHH:MM:SS an toàn với mọi cấu hình ngôn ngữ SQL Server.
    """
    stamp = ts.strftime("%Y-%m-%dT%H:%M:%S")
    values = ",\n    ".join(
        f"('{name}', {'NULL' if v is None else v}, '{stamp}')" for name, v in rows
    )
    return (
        f"INSERT INTO {SQL_TABLE} (metric, [values], updatedate)\n"
        f"VALUES\n    {values};"
    )


def write_db(sql):
    """Chạy câu INSERT trên SQL Server (cần: pip install pyodbc, biến SQL_CONN_STR)."""
    conn_str = os.getenv("SQL_CONN_STR", "")
    if not conn_str:
        sys.exit("Thiếu SQL_CONN_STR trong .env")
    try:
        import pyodbc
    except ImportError:
        sys.exit("Chưa cài pyodbc -> pip install pyodbc")
    with pyodbc.connect(conn_str, timeout=15) as conn:  # thoát khối with sẽ commit
        conn.cursor().execute(sql)


def main():
    if not PROMETHEUS_URL or not BEARER_TOKEN:
        sys.exit("Thiếu PROMETHEUS_URL hoặc PROMETHEUS_BEARER_TOKEN trong .env")

    try:
        prom_query("up")  # test kết nối
        if "--debug" in sys.argv:
            print_debug()
            return
        info = get_cluster_info()
    except requests.exceptions.SSLError as e:
        sys.exit(f"Lỗi SSL: {e}\n-> Đặt PROMETHEUS_INSECURE_SKIP_TLS_VERIFY=true")
    except requests.exceptions.ConnectionError as e:
        sys.exit(f"Không kết nối được tới Grafana (VPN/DNS?): {e}")
    except requests.exceptions.Timeout:
        sys.exit(f"Timeout sau {TIMEOUT}s -> tăng PROMETHEUS_TIMEOUT_MS")
    except requests.HTTPError as e:
        code = e.response.status_code
        hints = {
            401: "Token sai hoặc hết hạn -> tạo lại Service Account token",
            403: "Token không có quyền query datasource này",
            404: "Sai datasource uid trong PROMETHEUS_URL",
        }
        sys.exit(f"HTTP {code}: {hints.get(code, e.response.text[:300])}")
    except RuntimeError as e:
        sys.exit(str(e))

    if "--sql" in sys.argv:
        rows = flatten(info)
        sql = build_insert_sql(rows, datetime.now())
        print(sql)
        return

    if "--json" in sys.argv:
        print(json.dumps(info, indent=2, ensure_ascii=False))
        return

    # Mặc định INSERT vào SQL Server
    rows = flatten(info)
    sql = build_insert_sql(rows, datetime.now())

    try:
        write_db(sql)
        print(f"[+] INSERT thành công {len(rows)} dòng vào {SQL_TABLE}")

    except Exception as e:
        print(f"[ERROR] INSERT SQL Server thất bại: {e}")
        sys.exit(1)

    # In báo cáo
    print_report(info)


if __name__ == "__main__":
    main()