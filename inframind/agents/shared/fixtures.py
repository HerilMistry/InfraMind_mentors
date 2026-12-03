import math
from datetime import datetime, timezone
from typing import Any, Dict, Optional

T0 = datetime(2026, 6, 13, 10, 5, tzinfo=timezone.utc).timestamp()


def _pod(
    name: str,
    app: str,
    ver: str,
    restarts: int = 0,
    term: Optional[Dict[str, Any]] = None,
    ready: bool = True,
    limit: str = "2Gi",
    node: str = "node-1",
) -> Dict[str, Any]:
    return {
        "name": name,
        "app": app,
        "node": node,
        "ready": ready,
        "restarts": restarts,
        "version": ver,
        "limits": {"memory": limit},
        "last_terminated": term,
    }


def traffic_surge_incident(now: Optional[float] = None) -> Dict[str, Any]:
    """Synthetic traffic-surge OOM incident fixture on inference-service in prod."""
    now_ts = T0 if now is None else now
    mem, rps = [], []
    for i in range(181):
        m = 180 - i
        base = 100 + 3 * math.sin(i / 7)
        r = base * (1 + 2.2 * min(1, max(0, (40 - m) / 10))) if m <= 40 else base
        t = now_ts - m * 60
        rps.append((t, r))
        mem.append((t, min(0.99, 0.30 + 0.0021 * r)))
    pods = [
        _pod(
            "inference-service-7d9f-a1",
            "inference-service",
            "v5",
            2,
            {"reason": "OOMKilled", "exitCode": 137, "ts": now_ts - 30 * 60},
        ),
        _pod(
            "inference-service-7d9f-b2",
            "inference-service",
            "v5",
            1,
            {"reason": "OOMKilled", "exitCode": 137, "ts": now_ts - 27 * 60},
        ),
        _pod("inference-service-7d9f-c3", "inference-service", "v5"),
    ]
    logs = {
        "inference-service-7d9f-a1": [
            {"ts": now_ts - 33 * 60, "line": "WARN memory usage 94% of limit"},
            {"ts": now_ts - 31 * 60, "line": "WARN memory usage 98% of limit"},
        ],
        "inference-service-7d9f-b2": [
            {"ts": now_ts - 29 * 60, "line": "WARN memory usage 97% of limit"},
        ],
    }
    ev = [
        {
            "ts": now_ts - 38 * 60,
            "reason": "ScalingLimited",
            "type": "Warning",
            "object": "horizontalpodautoscaler/inference-service",
            "message": "the desired replica count is more than the maximum replica count",
        }
    ]
    return {
        "service": "inference-service",
        "now": now_ts,
        "metrics": {"memory_pressure": 0.97, "cpu": 62},
        "history": {"memory_pressure": mem, "rps": rps},
        "events": [
            {
                "ts": now_ts - 48 * 3600,
                "type": "deploy",
                "service": "inference-service",
                "version": "v5",
            }
        ],
        "k8s": {"namespace": "prod", "pods": pods, "events": ev, "logs": logs},
    }


def memory_leak_incident(now: Optional[float] = None) -> Dict[str, Any]:
    """Synthetic 28h sawtooth memory-leak incident fixture on inference-service."""
    now_ts = T0 if now is None else now
    mem, rps = [], []
    dep_age_h, rate = 28.23, 0.14
    for i in range(181):
        t = now_ts - (180 - i) * 600
        h = (t - (now_ts - dep_age_h * 3600)) / 3600
        mem.append((t, 0.30 + (0.14 * (h % ((0.97 - 0.30) / rate)) if h >= 0 else 0.0)))
        rps.append((t, 100 + 25 * math.sin(2 * math.pi * t / 86400)))
    pods = [
        _pod(
            "inference-service-5c4d-k9",
            "inference-service",
            "v2.3.1",
            5,
            {"reason": "OOMKilled", "exitCode": 137, "ts": now_ts - 4.3 * 3600},
        )
    ]
    logs = {
        "inference-service-5c4d-k9": [
            {"ts": now_ts - 20 * 60, "line": "WARN memory usage 90% of limit"},
            {"ts": now_ts - 4.3 * 3600 - 2, "line": "ERROR unhandled exception while handling request"},
            {"ts": now_ts - 4.3 * 3600 - 1, "line": 'File "/app/cache.py", line 88, in put'},
            {"ts": now_ts - 4.3 * 3600, "line": "MemoryError: Out of memory"},
        ]
    }
    return {
        "service": "inference-service",
        "now": now_ts,
        "metrics": {"memory_pressure": mem[-1][1], "cpu": 40},
        "history": {"memory_pressure": mem, "rps": rps},
        "events": [
            {
                "ts": now_ts - dep_age_h * 3600,
                "type": "deploy",
                "service": "inference-service",
                "version": "v2.3.1",
            }
        ],
        "k8s": {"namespace": "prod", "pods": pods, "events": [], "logs": logs},
    }


def dependency_outage_incident(now: Optional[float] = None) -> Dict[str, Any]:
    """Synthetic downstream dependency outage fixture (checkout -> redis-master-0)."""
    now_ts = T0 if now is None else now
    mem, rps = [], []
    for i in range(61):
        t = now_ts - (60 - i) * 60
        mem.append((t, 0.42 + 0.004 * math.sin(i)))
        rps.append((t, 120 + 4 * math.sin(i / 3)))
    pods = [
        _pod(f"checkout-6b8f-x{i}", "checkout", "v77", 0, None, ready=False, limit="1Gi")
        for i in range(1, 4)
    ]
    pods.append(
        _pod(
            "redis-master-0",
            "redis-master",
            "7.2",
            3,
            {"reason": "OOMKilled", "exitCode": 137, "ts": now_ts - 14 * 60},
            ready=False,
            limit="512Mi",
            node="node-2",
        )
    )
    logs = {
        p["name"]: [
            {
                "ts": now_ts - 13 * 60 + 20 * k,
                "line": "ERROR redis.exceptions.ConnectionError: Error 111 connecting to redis-master:6379. Connection refused.",
            }
            for k in range(38)
        ]
        + [{"ts": now_ts - 60, "line": "INFO GET /healthz 503"}]
        for p in pods[:3]
    }
    logs["redis-master-0"] = [
        {
            "ts": now_ts - 15 * 60,
            "line": "# WARNING Can't save in background: fork: Cannot allocate memory",
        }
    ]
    ev = [
        {
            "ts": now_ts - 12 * 60,
            "reason": "Unhealthy",
            "type": "Warning",
            "object": f"pod/{p['name']}",
            "message": "Readiness probe failed: HTTP probe failed with statuscode: 503",
        }
        for p in pods[:3]
    ]
    ev.append(
        {
            "ts": now_ts - 10 * 60,
            "reason": "BackOff",
            "type": "Warning",
            "object": "pod/redis-master-0",
            "message": "Back-off restarting failed container",
        }
    )
    return {
        "service": "checkout",
        "now": now_ts,
        "metrics": {"cpu": 35, "memory_pressure": 0.42, "synthetic_success_rate": 0.55},
        "history": {"memory_pressure": mem, "rps": rps},
        "events": [],
        "k8s": {"namespace": "prod", "pods": pods, "events": ev, "logs": logs},
    }
