import os
import time
import threading
import logging
from datetime import datetime, timezone
from urllib.parse import urlparse

import psycopg2
from flask import Flask, jsonify

# Конфигурация из переменных окружения 
INSTANCE_ID = os.getenv("INSTANCE_ID", "unknown")
PORT        = int(os.getenv("PORT", "5000"))

DATABASE_URL = os.getenv("DATABASE_URL")
if DATABASE_URL:
    result = urlparse(DATABASE_URL)
    DB_HOST = result.hostname
    DB_NAME = result.path[1:]
    DB_USER = result.username
    DB_PASSWORD = result.password
else:
    DB_HOST     = os.getenv("DB_HOST", "db")
    DB_NAME     = os.getenv("DB_NAME", "appdb")
    DB_USER     = os.getenv("DB_USER", "postgres")
    DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")

COUNTER_STORAGE = os.getenv("COUNTER_STORAGE", "memory")

# Включение/выключение фоновой задачи (из docker-compose)
ENABLE_JOB = os.getenv("ENABLE_JOB", "1") == "1"

# Параметры фоновой задачи
JOB_KEY = 7001          # ключ рекомендательной блокировки
JOB_INTERVAL = 10       # период фоновой задачи, сек

logging.basicConfig(
    level=logging.INFO,
    format=f"[{INSTANCE_ID}] %(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

app = Flask(__name__)


def get_conn():
    return psycopg2.connect(
        host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD
    )


# Переменные для хранения в памяти
_memory_value = 0
_memory_lock = threading.Lock()


def increment_visits():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE counters SET value = value + 1 WHERE name = 'visits' RETURNING value"
        )
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("counter 'visits' is not initialized")
        return int(row[0])


def get_visits():
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT value FROM counters WHERE name = 'visits'")
        row = cur.fetchone()
        return int(row[0]) if row else 0


def inc_counter():
    global _memory_value
    if COUNTER_STORAGE == "memory":
        with _memory_lock:
            _memory_value += 1
            return _memory_value
    return increment_visits()


def read_counter():
    if COUNTER_STORAGE == "memory":
        with _memory_lock:
            return _memory_value
    return get_visits()


# Эндпоинты 
@app.route("/health")
def health():
    return jsonify(status="ok", instance_id=INSTANCE_ID, storage=COUNTER_STORAGE)


@app.route("/process")
def process():
    return jsonify(instance_id=INSTANCE_ID)


@app.route("/visits", methods=["POST"])
def add_visit():
    value = inc_counter()
    return jsonify(instance_id=INSTANCE_ID, status="incremented", visits=value)


@app.route("/visits", methods=["GET"])
def get_visits_endpoint():
    value = read_counter()
    return jsonify(instance_id=INSTANCE_ID, visits=value)


# Фоновая задача 
def current_slot():
    """Возвращает начало текущего 10-секундного интервала (UTC)."""
    now = datetime.now(timezone.utc)
    return now.replace(microsecond=0, second=(now.second // JOB_INTERVAL) * JOB_INTERVAL)


def run_periodic_job(instance_id: str) -> bool:
    slot = current_slot()
    conn = get_conn()
    
    try:
        with conn:  # одна транзакция
            with conn.cursor() as cur:
                # пробуем взять рекомендательную блокировку на транзакцию
                cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (JOB_KEY,))
                got = cur.fetchone()[0]
                if not got:
                    log.info("instance=%s job skipped: advisory lock is busy", instance_id)
                    return False

                # проверяем, не выполнена ли задача в этом интервале
                cur.execute("SELECT 1 FROM job_runs WHERE slot = %s", (slot,))
                if cur.fetchone():
                    log.info("instance=%s job skipped: slot %s already done", instance_id, slot.isoformat())
                    return False

                # выполняем задачу и фиксируем запись
                log.info("instance=%s RUN JOB for slot %s", instance_id, slot.isoformat())
                cur.execute(
                    "INSERT INTO job_runs(slot, instance_id) VALUES (%s, %s)",
                    (slot, instance_id),
                )
                return True
    except Exception as e:
        log.error("Job failed: %s", e)
        return False
    finally:
        conn.close()


def job_loop():
    while True:
        try:
            run_periodic_job(INSTANCE_ID)
        except Exception as e:
            log.error("job loop error: %s", e)
        time.sleep(JOB_INTERVAL)


if __name__ == "__main__":
    if ENABLE_JOB:
        threading.Thread(target=job_loop, daemon=True).start()
        log.info("Background job enabled")
    else:
        log.info("Background job disabled")

    app.run(host="0.0.0.0", port=PORT, debug=False)