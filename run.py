# -*- coding: utf-8 -*-
"""
Tracking Scheduler
Chạy toàn bộ 7 tiến trình trong repository KayXCrypto/Tracking theo chu kỳ 1 giờ.

Cách chạy:
    python run_all.py

Mặc định:
- Chạy ngay một chu kỳ khi khởi động.
- Chạy tuần tự từng tiến trình để tránh nhiều tiến trình cùng ghi SQL Server.
- Chờ 60 phút sau khi hoàn tất chu kỳ rồi chạy lại.
- ES_Detail.py được gọi theo chế độ ONE-SHOT (một lần thu thập),
  vì main_loop() gốc của file này chạy vô hạn mỗi 5 phút.
- Log được lưu trong thư mục logs/<thời gian chạy>/.
"""

from __future__ import annotations

import importlib.util
import logging
import os
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path
from subprocess import STDOUT, run, TimeoutExpired


# ---------------------------------------------------------------------
# SETTINGS
# ---------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent
LOG_DIR = BASE_DIR / "logs"

INTERVAL_SECONDS = 60 * 60       # 1 giờ sau khi hoàn tất một chu kỳ
TASK_TIMEOUT_SECONDS = 55 * 60   # Timeout riêng cho mỗi tiến trình
RUN_IMMEDIATELY = True           # True: chạy ngay khi mở scheduler

# Thứ tự chạy tuần tự. ES_Detail được xử lý riêng bên dưới.
SCRIPT_TASKS = [
    "ES_tracking.py",
    "airflow.py",
    "aks_tracking.py",
    "harbor.py",
    "nifi_info.py",
    "nifi_test.py",
]

STOP_ON_ERROR = False            # Một tiến trình lỗi vẫn chạy các tiến trình sau


# ---------------------------------------------------------------------
# LOGGING
# ---------------------------------------------------------------------
def create_logger() -> logging.Logger:
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    logger = logging.getLogger("TrackingScheduler")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    logger.addHandler(console)

    log_file = LOG_DIR / "scheduler.log"
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger


LOGGER = create_logger()


def create_cycle_log_dir() -> Path:
    folder = LOG_DIR / datetime.now().strftime("%Y%m%d_%H%M%S")
    folder.mkdir(parents=True, exist_ok=True)
    return folder


# ---------------------------------------------------------------------
# ONE-SHOT EXECUTION FOR ES_Detail.py
# ---------------------------------------------------------------------
def run_es_detail_once(log_path: Path) -> int:
    """
    ES_Detail.py hiện có main_loop() với while True + sleep 300 giây.
    Không gọi main_loop() ở đây vì sẽ chiếm scheduler mãi mãi.
    Thay vào đó tái sử dụng các hàm có sẵn để thu thập và insert đúng 1 batch.
    """
    import contextlib

    script_path = BASE_DIR / "ES_Detail.py"
    if not script_path.is_file():
        raise FileNotFoundError(f"Không tìm thấy {script_path}")

    with log_path.open("w", encoding="utf-8") as log_file:
        with contextlib.redirect_stdout(log_file), contextlib.redirect_stderr(log_file):
            LOGGER.info("ES_Detail: bắt đầu chạy one-shot")

            spec = importlib.util.spec_from_file_location(
                "tracking_es_detail_module", script_path
            )
            if spec is None or spec.loader is None:
                raise RuntimeError("Không thể load ES_Detail.py")

            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)

            conn = None
            try:
                conn = module.get_db_connection()
                if conn is None:
                    raise RuntimeError("ES_Detail: không kết nối được SQL Server")

                records = module.fetch_opensearch_data()
                if records is None:
                    raise RuntimeError("ES_Detail: lấy dữ liệu OpenSearch thất bại")

                if not records:
                    print("Không có OpenSearch index đang mở.")
                    return 0

                success = 0
                failed = 0

                for item in records:
                    index_name = item.get("index")
                    docs_count = item.get("docs.count")
                    store_size = item.get("store.size")
                    primary_size = item.get("pri.store.size")
                    replica_size = item.get("rep.store.size")
                    node_names = item.get("node_names", "N/A")

                    if not index_name or docs_count is None or not store_size:
                        print(f"Bỏ qua bản ghi thiếu dữ liệu: {item}")
                        failed += 1
                        continue

                    if module.insert_es_detail(
                        conn,
                        index_name,
                        docs_count,
                        store_size,
                        primary_size,
                        replica_size,
                        node_names,
                    ):
                        success += 1
                    else:
                        failed += 1

                print(
                    f"ES_Detail hoàn tất: {success} thành công, "
                    f"{failed} thất bại, tổng {len(records)} index."
                )

                return 0 if failed == 0 else 1

            finally:
                if conn is not None:
                    conn.close()


# ---------------------------------------------------------------------
# RUN A NORMAL PYTHON SCRIPT
# ---------------------------------------------------------------------
def run_script(script_name: str, cycle_log_dir: Path) -> int:
    script_path = BASE_DIR / script_name

    if not script_path.is_file():
        LOGGER.error("Không tìm thấy file: %s", script_path)
        return 2

    log_path = cycle_log_dir / f"{Path(script_name).stem}.log"
    LOGGER.info("Bắt đầu: %s", script_name)
    started = time.monotonic()

    try:
        with log_path.open("w", encoding="utf-8") as output:
            result = run(
                [sys.executable, "-u", str(script_path)],
                cwd=str(BASE_DIR),
                stdout=output,
                stderr=STDOUT,
                timeout=TASK_TIMEOUT_SECONDS,
                check=False,
            )

        elapsed = time.monotonic() - started

        if result.returncode == 0:
            LOGGER.info(
                "THÀNH CÔNG: %s | %.1f giây | log: %s",
                script_name, elapsed, log_path,
            )
        else:
            LOGGER.error(
                "THẤT BẠI: %s | exit code=%s | %.1f giây | log: %s",
                script_name, result.returncode, elapsed, log_path,
            )

        return result.returncode

    except TimeoutExpired:
        LOGGER.exception(
            "TIMEOUT: %s chạy quá %s giây. Log: %s",
            script_name, TASK_TIMEOUT_SECONDS, log_path,
        )
        return 124

    except Exception:
        LOGGER.exception("Lỗi khi chạy %s", script_name)
        return 1


# ---------------------------------------------------------------------
# ONE CYCLE
# ---------------------------------------------------------------------
def run_cycle() -> bool:
    cycle_started = time.monotonic()
    cycle_log_dir = create_cycle_log_dir()

    LOGGER.info("=" * 72)
    LOGGER.info("BẮT ĐẦU CHU KỲ TRACKING")
    LOGGER.info("Thư mục log: %s", cycle_log_dir)
    LOGGER.info("=" * 72)

    results: list[tuple[str, int]] = []

    # ES_Detail: one-shot, không chạy main_loop() vô hạn.
    es_log = cycle_log_dir / "ES_Detail.log"
    try:
        LOGGER.info("Bắt đầu: ES_Detail.py (one-shot)")
        start = time.monotonic()
        exit_code = run_es_detail_once(es_log)
        elapsed = time.monotonic() - start
        results.append(("ES_Detail.py", exit_code))

        if exit_code == 0:
            LOGGER.info("THÀNH CÔNG: ES_Detail.py | %.1f giây", elapsed)
        else:
            LOGGER.error("THẤT BẠI: ES_Detail.py | exit code=%s", exit_code)

    except Exception:
        with es_log.open("a", encoding="utf-8") as f:
            traceback.print_exc(file=f)
        LOGGER.exception("Lỗi khi chạy ES_Detail.py")
        results.append(("ES_Detail.py", 1))

    if STOP_ON_ERROR and results[-1][1] != 0:
        LOGGER.error("Dừng chu kỳ do STOP_ON_ERROR=True")
    else:
        for script in SCRIPT_TASKS:
            exit_code = run_script(script, cycle_log_dir)
            results.append((script, exit_code))

            if STOP_ON_ERROR and exit_code != 0:
                LOGGER.error("Dừng chu kỳ do %s bị lỗi", script)
                break

    elapsed = time.monotonic() - cycle_started
    success_count = sum(1 for _, code in results if code == 0)
    failed = [(name, code) for name, code in results if code != 0]

    LOGGER.info("-" * 72)
    LOGGER.info(
        "KẾT THÚC CHU KỲ | Thành công: %s/%s | Thời gian: %.1f giây",
        success_count, len(results), elapsed,
    )

    if failed:
        LOGGER.error("Các tiến trình lỗi: %s", failed)
    else:
        LOGGER.info("Tất cả tiến trình hoàn tất thành công.")

    LOGGER.info("Log chi tiết: %s", cycle_log_dir)
    LOGGER.info("-" * 72)

    return not failed


# ---------------------------------------------------------------------
# SCHEDULER LOOP
# ---------------------------------------------------------------------
def main() -> None:
    LOGGER.info("Tracking Scheduler đã khởi động.")
    LOGGER.info("Thư mục project: %s", BASE_DIR)
    LOGGER.info("Chu kỳ: %s phút sau khi hoàn tất mỗi lượt.", INTERVAL_SECONDS // 60)
    LOGGER.info("Python: %s", sys.executable)

    try:
        if RUN_IMMEDIATELY:
            run_cycle()

        while True:
            LOGGER.info(
                "Chờ %s phút trước chu kỳ tiếp theo...",
                INTERVAL_SECONDS // 60,
            )
            time.sleep(INTERVAL_SECONDS)
            run_cycle()

    except KeyboardInterrupt:
        LOGGER.info("Nhận Ctrl+C. Đang dừng scheduler an toàn...")
    finally:
        LOGGER.info("Tracking Scheduler đã dừng.")


if __name__ == "__main__":
    main()
