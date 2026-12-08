import time
import threading
import logging
import os

import requests
from flask import Flask, jsonify, request, Response

logging.basicConfig(
    level=logging.INFO,
    format="[balancer] %(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger(__name__)
app = Flask(__name__)

# Пул экземпляров и блокировки
_instances = [
    {"host": "service1", "port": 5001, "active": True},
    {"host": "service2", "port": 5002, "active": True},
    {"host": "service3", "port": 5003, "active": True},
]
_lock = threading.Lock()
_rr_index = 0

# Функции управления пулом
def add_instance(host: str, port: int) -> bool:
    with _lock:
        for inst in _instances:
            if inst["host"] == host and inst["port"] == port:
                return False
        _instances.append({"host": host, "port": port, "active": True})
        return True

def remove_instance(host: str, port: int) -> bool:
    global _instances
    with _lock:
        initial_len = len(_instances)
        _instances = [
            inst for inst in _instances 
            if not (inst["host"] == host and inst["port"] == port)
        ]
        return len(_instances) < initial_len

# Health Check (Фоновая проверка)
def health_loop():
    while True:
        with _lock:
            snapshot = [dict(i) for i in _instances]
        
        for inst in snapshot:
            url = f"http://{inst['host']}:{inst['port']}/health"
            try:
                r = requests.get(url, timeout=1.0)
                is_active = (r.status_code == 200)
            except requests.RequestException:
                is_active = False
            
            with _lock:
                for cur in _instances:
                    if cur["host"] == inst["host"] and cur["port"] == inst["port"]:
                        if cur["active"] != is_active:
                            log.info("Instance %s:%s -> %s", 
                                     inst["host"], inst["port"], 
                                     "UP" if is_active else "DOWN")
                        cur["active"] = is_active
                        break
        time.sleep(5)

# Round Robin (Выбор экземпляра)
def choose_instance():
    global _rr_index
    with _lock:
        active = [inst for inst in _instances if inst["active"]]
        if not active:
            return None
        
        inst = active[_rr_index % len(active)]
        _rr_index += 1
        return dict(inst) 

# Проксирование запросов
@app.route(
    "/",
    defaults={"path": ""},
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
)
@app.route(
    "/<path:path>",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
)
def proxy(path: str):
    inst = choose_instance()
    if inst is None:
        return jsonify(error="no active instances"), 503

    if path:
        url = f"http://{inst['host']}:{inst['port']}/{path}"
    else:
        url = f"http://{inst['host']}:{inst['port']}/"

    headers = {
        key: value
        for key, value in request.headers.items()
        if key.lower() not in ("host", "content-length")
    }

    try:
        resp = requests.request(
            method=request.method,
            url=url,
            headers=headers,
            data=request.get_data(),
            params=request.args,
            timeout=5,
        )
    except requests.RequestException as exc:
        log.error("Proxy error: %s", exc)
        return jsonify(error=f"upstream error: {exc}"), 502

    # Исключаем заголовки, которые нельзя дублировать в ответе
    excluded_headers = {
        "content-encoding", "content-length", "transfer-encoding", "connection"
    }
    response_headers = [
        (k, v) for k, v in resp.headers.items()
        if k.lower() not in excluded_headers
    ]

    return Response(
        resp.content,
        status=resp.status_code,
        headers=response_headers,
    )

# Служебные эндпоинты (управление пулом)
@app.route("/instances", methods=["GET"])
def list_instances():
    with _lock:
        return jsonify(_instances)

@app.route("/instances", methods=["POST"])
def api_add_instance():
    data = request.get_json(force=True)
    host, port = data["host"], int(data["port"])
    success = add_instance(host, port)
    if not success:
        return jsonify(error="instance already exists"), 400
    return jsonify(status="added", host=host, port=port)

@app.route("/instances/<host>:<int:port>", methods=["DELETE"])
def api_remove_instance(host, port):
    success = remove_instance(host, port)
    if not success:
        return jsonify(error="instance not found"), 404
    return jsonify(status="deleted", host=host, port=port)


if __name__ == "__main__":
    threading.Thread(target=health_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=8000, debug=False)