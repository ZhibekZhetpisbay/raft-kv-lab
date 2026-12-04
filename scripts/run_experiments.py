#!/usr/bin/env python3
"""Run the two fault-tolerance experiments required by the assignment.

Only Python's standard library and Docker Compose are required.
The script writes results/results.json and results/experiment-report.md.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "results"
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml")]
NETWORK = "raft-kv-lab_raft-net"
NODES = {
    "node1": {"url": "http://localhost:8081", "container": "raft-kv-node1", "service": "node1", "alias": "node1-raft"},
    "node2": {"url": "http://localhost:8082", "container": "raft-kv-node2", "service": "node2", "alias": "node2-raft"},
    "node3": {"url": "http://localhost:8083", "container": "raft-kv-node3", "service": "node3", "alias": "node3-raft"},
}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


NO_REDIRECT_OPENER = urllib.request.build_opener(NoRedirect)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def docker_compose(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    command = COMPOSE + list(args)
    print("$", " ".join(command), flush=True)
    return subprocess.run(command, cwd=ROOT, text=True, capture_output=False, check=check)


def raw_request(method: str, url: str, payload: dict[str, Any] | None = None, timeout: float = 2.0):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    try:
        with NO_REDIRECT_OPENER.open(request, timeout=timeout) as response:
            body = response.read().decode("utf-8", errors="replace")
            return response.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(body) if body else {}
        except json.JSONDecodeError:
            parsed = {"raw": body}
        return exc.code, parsed


def get_json(url: str, path: str, timeout: float = 2.0) -> dict[str, Any]:
    status, body = raw_request("GET", url + path, timeout=timeout)
    if status != 200:
        raise RuntimeError(f"GET {url + path} returned HTTP {status}: {body}")
    return body


def put_json(url: str, key: str, value: str, timeout: float = 2.0):
    return raw_request("PUT", f"{url}/kv/{key}", {"value": value}, timeout=timeout)


def collect_statuses() -> dict[str, dict[str, Any]]:
    statuses: dict[str, dict[str, Any]] = {}
    for node_id, config in NODES.items():
        try:
            statuses[node_id] = get_json(config["url"], "/status", timeout=0.8)
        except Exception:
            continue
    return statuses


def wait_for_leader(timeout: float = 60.0, excluded: set[str] | None = None) -> tuple[str, dict[str, Any]]:
    excluded = excluded or set()
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = collect_statuses()
        for node_id, status in last.items():
            if node_id not in excluded and status.get("is_leader") is True:
                return node_id, status
        time.sleep(0.25)
    raise TimeoutError(f"no leader elected within {timeout:.1f}s; last status={last}")


def wait_for_all_nodes(timeout: float = 60.0) -> dict[str, dict[str, Any]]:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = collect_statuses()
        if len(last) == 3:
            return last
        time.sleep(0.5)
    raise TimeoutError(f"not all three nodes are reachable; found {sorted(last)}")


def wait_for_equal_states(timeout: float = 60.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_states: dict[str, Any] = {}
    while time.monotonic() < deadline:
        states = {}
        for node_id, config in NODES.items():
            try:
                states[node_id] = get_json(config["url"], "/debug/state", timeout=1.0)
            except Exception:
                break
        last_states = states
        if len(states) == 3:
            payloads = [states[node_id].get("items", {}) for node_id in sorted(states)]
            indexes = [states[node_id].get("applied_index", 0) for node_id in sorted(states)]
            if payloads[0] == payloads[1] == payloads[2] and indexes[0] == indexes[1] == indexes[2]:
                return {"converged": True, "applied_indexes": dict(zip(sorted(states), indexes)), "keys": len(payloads[0]), "states": states}
        time.sleep(0.5)
    return {"converged": False, "last_states": last_states}


def assert_put_ok(node_id: str, key: str, value: str) -> dict[str, Any]:
    status, body = put_json(NODES[node_id]["url"], key, value, timeout=5.0)
    if status != 200 or body.get("status") != "committed":
        raise RuntimeError(f"PUT {key} did not commit through {node_id}: HTTP {status}, {body}")
    return body


def experiment_leader_failure() -> dict[str, Any]:
    print("\n=== Experiment 1: leader failure during writes ===", flush=True)
    experiment_started_at = utc_now()
    wait_for_all_nodes()
    leader_id, leader_status = wait_for_leader()
    preserved_key = "confirmed-before-leader-failure"
    preserved_value = "this-write-was-committed-before-the-crash"
    assert_put_ok(leader_id, preserved_key, preserved_value)

    writer_results: list[dict[str, Any]] = []
    writer_stop = threading.Event()

    def continuous_writer() -> None:
        sequence = 0
        while not writer_stop.is_set():
            key = f"during-failure-{sequence:03d}"
            value = f"value-{sequence:03d}"
            started = time.monotonic()
            try:
                status, body = put_json(NODES[leader_id]["url"], key, value, timeout=0.7)
            except Exception as exc:
                status, body = 0, {"error": str(exc)}
            writer_results.append({
                "key": key,
                "value": value,
                "http_status": status,
                "committed": status == 200 and body.get("status") == "committed",
                "duration_ms": round((time.monotonic() - started) * 1000, 2),
                "response": body,
            })
            sequence += 1
            time.sleep(0.06)

    writer = threading.Thread(target=continuous_writer, daemon=True)
    writer.start()
    time.sleep(0.25)

    failure_started = time.monotonic()
    docker_compose("stop", "--timeout", "3", NODES[leader_id]["service"])

    recovered_leader = None
    recovery_write = None
    recovery_ms = None
    deadline = time.monotonic() + 60.0
    probe_key = "write-after-leader-failure"
    while time.monotonic() < deadline:
        try:
            candidate_id, _ = wait_for_leader(timeout=1.0, excluded={leader_id})
            response = put_json(NODES[candidate_id]["url"], probe_key, "accepted-by-new-leader", timeout=1.5)
            if response[0] == 200 and response[1].get("status") == "committed":
                recovered_leader = candidate_id
                recovery_write = response[1]
                recovery_ms = round((time.monotonic() - failure_started) * 1000, 2)
                break
        except Exception:
            pass
        time.sleep(0.2)

    writer_stop.set()
    writer.join(timeout=5.0)
    if recovered_leader is None:
        raise TimeoutError("cluster did not elect a new leader and accept a write within 60 seconds")

    # The stopped node is restarted after a quorum write. It must replay the log.
    docker_compose("start", NODES[leader_id]["service"])
    wait_for_all_nodes(timeout=60.0)
    convergence = wait_for_equal_states(timeout=60.0)

    # Check every write whose HTTP response confirmed a commit, plus fixed test keys.
    confirmed = [item for item in writer_results if item["committed"]]
    expected = {preserved_key: preserved_value, probe_key: "accepted-by-new-leader"}
    expected.update({item["key"]: item["value"] for item in confirmed})
    states = convergence.get("states", {})
    missing_or_different: dict[str, dict[str, Any]] = {}
    if convergence.get("converged"):
        for node_id, state in states.items():
            values = state.get("items", {})
            for key, value in expected.items():
                if values.get(key) != value:
                    missing_or_different.setdefault(node_id, {})[key] = {"expected": value, "actual": values.get(key)}

    return {
        "experiment": "leader_failure_during_writes",
        "started_at_utc": experiment_started_at,
        "failed_leader": leader_id,
        "leader_before_failure": leader_status,
        "new_leader": recovered_leader,
        "recovery_time_ms": recovery_ms,
        "recovery_definition": "time from starting `docker compose stop` until a new leader accepts a committed PUT",
        "write_attempts_during_failure": len(writer_results),
        "confirmed_writes_during_failure_window": len(confirmed),
        "failed_or_unconfirmed_attempts": len(writer_results) - len(confirmed),
        "confirmed_write_details": confirmed,
        "recovery_write": recovery_write,
        "replica_convergence": {k: v for k, v in convergence.items() if k != "states"},
        "missing_or_different_confirmed_data": missing_or_different,
        "data_consistent": bool(convergence.get("converged")) and not missing_or_different,
    }


def experiment_network_partition() -> dict[str, Any]:
    print("\n=== Experiment 2: isolate one follower from the Raft network ===", flush=True)
    experiment_started_at = utc_now()
    wait_for_all_nodes()
    leader_id, leader_status = wait_for_leader()
    isolated_id = next(node_id for node_id in NODES if node_id != leader_id)

    seed_key = "replicated-before-network-partition"
    seed_value = "seed-value"
    assert_put_ok(leader_id, seed_key, seed_value)

    # Keep the isolated node attached to client-net so its API is reachable from localhost.
    # Remove only its membership in raft-net, where the peer-to-peer Raft traffic flows.
    subprocess.run(["docker", "network", "disconnect", NETWORK, NODES[isolated_id]["container"]], cwd=ROOT, check=True)
    time.sleep(1.5)

    isolated_key = "must-not-commit-on-isolated-node"
    isolated_status, isolated_response = put_json(NODES[isolated_id]["url"], isolated_key, "no-quorum", timeout=2.0)
    isolated_rejected = isolated_status in (307, 503, 502, 504)

    majority_key = "committed-by-majority-during-partition"
    majority_value = "two-nodes-form-a-quorum"
    majority_leader_id, _ = wait_for_leader(timeout=10.0, excluded={isolated_id})
    majority_write = assert_put_ok(majority_leader_id, majority_key, majority_value)
    majority_read_status, majority_read = raw_request("GET", f"{NODES[majority_leader_id]['url']}/kv/{majority_key}")

    # Reattach with the original Raft-only DNS alias and wait for log catch-up.
    subprocess.run([
        "docker", "network", "connect", "--alias", NODES[isolated_id]["alias"],
        NETWORK, NODES[isolated_id]["container"],
    ], cwd=ROOT, check=True)
    convergence = wait_for_equal_states(timeout=60.0)

    isolated_state = convergence.get("states", {}).get(isolated_id, {}) if convergence.get("converged") else {}
    isolated_items = isolated_state.get("items", {})
    return {
        "experiment": "single_node_network_partition",
        "started_at_utc": experiment_started_at,
        "leader_before_partition": leader_status,
        "majority_leader_during_partition": majority_leader_id,
        "isolated_node": isolated_id,
        "isolated_put_http_status": isolated_status,
        "isolated_put_response": isolated_response,
        "isolated_node_rejected_write": isolated_rejected,
        "majority_put_http_status": 200,
        "majority_put_response": majority_write,
        "majority_read_http_status": majority_read_status,
        "majority_read_response": majority_read,
        "replica_convergence": {k: v for k, v in convergence.items() if k != "states"},
        "isolated_node_has_seed_after_rejoin": isolated_items.get(seed_key) == seed_value,
        "isolated_node_has_majority_write_after_rejoin": isolated_items.get(majority_key) == majority_value,
        "data_consistent_after_rejoin": bool(convergence.get("converged")),
    }


def render_report(results: dict[str, Any]) -> str:
    failure = results.get("leader_failure", {})
    partition = results.get("network_partition", {})
    lines = [
        "# Отчёт по СРС 2: отказоустойчивое реплицированное хранилище «ключ–значение»",
        "",
        f"Дата запуска экспериментов (UTC): {results.get('created_at_utc', 'не указана')}",
        "",
        "## 1. Эксперимент: отказ лидера во время записи",
        "",
        f"- Узел, остановленный в качестве лидера: `{failure.get('failed_leader', 'не выполнено')}`",
        f"- Новый лидер: `{failure.get('new_leader', 'не определён')}`",
        f"- Время восстановления до успешной подтверждённой записи: **{failure.get('recovery_time_ms', 'нет данных')} мс**",
        f"- Запросов записи в окне отказа: {failure.get('write_attempts_during_failure', 'нет данных')}",
        f"- Записей, получивших подтверждение commit: {failure.get('confirmed_writes_during_failure_window', 'нет данных')}",
        f"- Неуспешных/неподтверждённых попыток: {failure.get('failed_or_unconfirmed_attempts', 'нет данных')}",
        f"- Сходимость реплик после возврата узла: {failure.get('replica_convergence', {}).get('converged', 'нет данных')}",
        f"- Подтверждённые данные сохранены: {failure.get('data_consistent', 'нет данных')}",
        "",
        "Интерпретация: подтверждённой считается только запись, для которой API вернул HTTP 200 и `status=committed`. Запросы с сетевой ошибкой, тайм-аутом или ответом 503 не считаются подтверждёнными. После возврата остановленного узла проверяются совпадение полного состояния FSM и индексов применения на всех трёх репликах.",
        "",
        "## 2. Эксперимент: разделение сети",
        "",
        f"- Изолированный узел: `{partition.get('isolated_node', 'не выполнено')}`",
        f"- HTTP-статус PUT к изолированному узлу: {partition.get('isolated_put_http_status', 'нет данных')}",
        f"- Изолированный узел отклонил запись: {partition.get('isolated_node_rejected_write', 'нет данных')}",
        f"- Большинство приняло запись: {partition.get('majority_put_http_status', 'нет данных') == 200}",
        f"- Сходимость всех реплик после восстановления сети: {partition.get('data_consistent_after_rejoin', 'нет данных')}",
        "",
        "Интерпретация: изолируется только `raft-net`, тогда как `client-net` сохраняется. Поэтому HTTP API узла остаётся доступен для контрольного запроса, но узел теряет связь с двумя другими участниками Raft. Два оставшихся узла образуют кворум из трёх и могут фиксировать новые записи. После подключения изолированный узел получает недостающие записи из журнала лидера.",
        "",
        "## 3. Консистентность и CAP",
        "",
        "Система ориентирована на CP: при сетевом разделении запись возможна только в компоненте, содержащем большинство голосующих узлов. При составе 3 узла кворум равен 2. Успешный PUT возвращается только после завершения Raft Apply Future, то есть после фиксации записи кворумом и применения её к машине состояний. GET обслуживается лидером после проверки лидерства через quorum round-trip и выполнения Barrier. Это обеспечивает линейно согласованную семантику при наличии кворума.",
        "",
        "При потере двух узлов из трёх оставшийся узел не имеет большинства. Он не должен подтверждать новые записи и не может безопасно обслуживать линейно согласованные чтения. Доступность операций временно теряется до восстановления кворума; подтверждённые ранее записи сохраняются на диске и восстанавливаются после возвращения узлов.",
        "",
        "## 4. Ограничения экспериментальной интерпретации",
        "",
        "Время восстановления зависит от таймеров Raft, времени остановки контейнера, планировщика ОС и нагрузки. В отчёт автоматически записывается измерение конкретного запуска; его нельзя переносить на другую машину как универсальную характеристику. Ответ HTTP 504 при тайм-ауте PUT трактуется как неопределённый исход, поскольку команда теоретически может быть зафиксирована позже. Поэтому он не включается в список подтверждённых записей.",
        "",
    ]
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the two Raft fault-tolerance experiments")
    parser.add_argument("--leader-failure", action="store_true", help="run only leader-failure experiment")
    parser.add_argument("--network-partition", action="store_true", help="run only network-partition experiment")
    args = parser.parse_args()

    if not args.leader_failure and not args.network_partition:
        run_failure = run_partition = True
    else:
        run_failure = args.leader_failure
        run_partition = args.network_partition

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    results: dict[str, Any] = {"created_at_utc": utc_now(), "project": "raft-kv-lab"}
    if run_failure:
        results["leader_failure"] = experiment_leader_failure()
    if run_partition:
        results["network_partition"] = experiment_network_partition()

    json_path = RESULTS_DIR / "results.json"
    md_path = RESULTS_DIR / "experiment-report.md"
    json_path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    md_path.write_text(render_report(results), encoding="utf-8")
    print(f"\nResults saved to:\n- {json_path}\n- {md_path}")

    all_ok = True
    if "leader_failure" in results:
        all_ok &= results["leader_failure"].get("data_consistent", False)
    if "network_partition" in results:
        p = results["network_partition"]
        all_ok &= p.get("isolated_node_rejected_write", False) and p.get("data_consistent_after_rejoin", False)
    return 0 if all_ok else 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("Interrupted by user", file=sys.stderr)
        raise SystemExit(130)
