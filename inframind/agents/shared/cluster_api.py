import json
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple


def _epoch(value: Any) -> float:
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    text = str(value).replace("Z", "")
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp()


class ClusterAPI:
    """Live Kubernetes + Prometheus telemetry collector for live pipeline mode and /cluster."""

    @staticmethod
    def _load_k8s_clients():
        from kubernetes import client, config

        try:
            config.load_incluster_config()
        except Exception:
            config.load_kube_config()
        return client.CoreV1Api()

    @staticmethod
    def _prom_query(prom_url: str, query: str) -> Optional[float]:
        if not prom_url:
            return None
        params = urllib.parse.urlencode({"query": query})
        try:
            with urllib.request.urlopen(f"{prom_url}/api/v1/query?{params}", timeout=4) as r:
                data = json.load(r)
            res = data.get("data", {}).get("result", [])
            return float(res[0]["value"][1]) if res else None
        except Exception:
            return None

    @staticmethod
    def _prom_range(prom_url: str, query: str, now_ts: float, minutes: int = 60, step: str = "60s") -> List[Tuple[float, float]]:
        if not prom_url:
            return []
        params = urllib.parse.urlencode(
            {"query": query, "start": now_ts - minutes * 60, "end": now_ts, "step": step}
        )
        try:
            with urllib.request.urlopen(f"{prom_url}/api/v1/query_range?{params}", timeout=5) as r:
                data = json.load(r)
            res = data.get("data", {}).get("result", [])
            return [(float(t), float(v)) for t, v in res[0]["values"]] if res else []
        except Exception:
            return []

    @classmethod
    def snapshot(
        cls,
        namespace: Optional[str] = None,
        service: str = "inference-service",
    ) -> Dict[str, Any]:
        """Capture a live cluster snapshot (pods, events, logs) and Prometheus history at now=time.time()."""
        ns = namespace or os.getenv("TARGET_NAMESPACE", "prod")
        prom_url = os.getenv("PROMETHEUS_URL", "").rstrip("/")
        now_ts = time.time()

        pods: List[Dict[str, Any]] = []
        events: List[Dict[str, Any]] = []
        logs: Dict[str, List[Dict[str, Any]]] = {}
        k8s_error: Optional[str] = None

        try:
            core_v1 = cls._load_k8s_clients()
            pod_list = core_v1.list_namespaced_pod(namespace=ns)
            for p in pod_list.items:
                cs_list = p.status.container_statuses or []
                cs = cs_list[0] if cs_list else None
                term = cs.last_state.terminated if (cs and cs.last_state and cs.last_state.terminated) else None
                meta = p.metadata
                labels = meta.labels or {}
                container = (p.spec.containers or [None])[0]
                limits = (container.resources.limits or {}) if (container and container.resources) else {}
                image = cs.image if cs and cs.image else (container.image if container else "")
                pods.append({
                    "name": meta.name,
                    "app": labels.get("app", meta.name),
                    "node": p.spec.node_name,
                    "ready": bool(cs.ready) if cs else False,
                    "restarts": int(cs.restart_count or 0) if cs else 0,
                    "version": labels.get("version", image.split(":")[-1] if ":" in image else "latest"),
                    "limits": limits,
                    "last_terminated": (
                        {
                            "reason": term.reason,
                            "exitCode": term.exit_code,
                            "ts": _epoch(term.finished_at),
                        }
                        if term and term.finished_at
                        else None
                    ),
                })

            ev_list = core_v1.list_namespaced_event(namespace=ns)
            for e in ev_list.items:
                ts_val = e.last_timestamp or e.event_time
                if ts_val:
                    obj = e.involved_object
                    events.append({
                        "ts": _epoch(ts_val),
                        "reason": e.reason,
                        "type": e.type,
                        "object": f"{(obj.kind or 'object').lower()}/{obj.name}",
                        "message": e.message or "",
                    })

            for p_info in pods:
                for prev in ([True, False] if p_info["restarts"] else [False]):
                    try:
                        raw_log = core_v1.read_namespaced_pod_log(
                            name=p_info["name"],
                            namespace=ns,
                            tail_lines=300,
                            timestamps=True,
                            previous=prev,
                        )
                    except Exception:
                        continue
                    for line in raw_log.splitlines():
                        tok, _, rest = line.partition(" ")
                        try:
                            logs.setdefault(p_info["name"], []).append(
                                {"ts": _epoch(tok[:19]), "line": rest}
                            )
                        except ValueError:
                            pass
        except Exception as exc:
            k8s_error = str(exc)

        history: Dict[str, List[Tuple[float, float]]] = {}
        metrics: Dict[str, float] = {}
        if prom_url:
            prom_queries = {
                "memory_pressure": "1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)",
                "cpu": '100 * (1 - avg(rate(node_cpu_seconds_total{mode="idle"}[2m])))',
                "rps": 'sum(rate(http_requests_total[1m]))',
            }
            for name, q in prom_queries.items():
                series = cls._prom_range(prom_url, q, now_ts)
                if series:
                    history[name] = series
                    metrics[name] = series[-1][1]

        snapshot: Dict[str, Any] = {
            "service": service,
            "now": now_ts,
            "metrics": metrics,
            "history": history,
            "events": [],
            "k8s": {"namespace": ns, "pods": pods, "events": events, "logs": logs},
        }
        if k8s_error:
            snapshot["k8s_error"] = k8s_error
        return snapshot

    @classmethod
    def cluster_overview(cls, namespace: Optional[str] = None) -> Dict[str, Any]:
        """Query live Kubernetes node/pod counts and Prometheus metrics for /cluster."""
        ns = namespace or os.getenv("TARGET_NAMESPACE", "prod")
        prom_url = os.getenv("PROMETHEUS_URL", "").rstrip("/")
        nodes_ready = 0
        nodes_total = 0
        pods_count = 0
        pods_ready = 0
        error: Optional[str] = None

        try:
            core_v1 = cls._load_k8s_clients()
            nodes = core_v1.list_node().items
            nodes_total = len(nodes)
            for n in nodes:
                conds = n.status.conditions or []
                if any(c.type == "Ready" and c.status == "True" for c in conds):
                    nodes_ready += 1
            pods = core_v1.list_namespaced_pod(namespace=ns).items
            pods_count = len(pods)
            for p in pods:
                cs = (p.status.container_statuses or [None])[0]
                if cs and cs.ready:
                    pods_ready += 1
        except Exception as exc:
            error = str(exc)

        cpu = cls._prom_query(prom_url, '100 * (1 - avg(rate(node_cpu_seconds_total{mode="idle"}[2m])))')
        mem = cls._prom_query(prom_url, "1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)")
        latency_s = cls._prom_query(
            prom_url,
            "histogram_quantile(0.99, sum(rate(http_request_duration_seconds_bucket[2m])) by (le))",
        )
        err_rate = cls._prom_query(
            prom_url,
            'sum(rate(http_requests_total{status=~"5.."}[2m])) / clamp_min(sum(rate(http_requests_total[2m])), 1e-6)',
        )

        return {
            "mode": "live",
            "namespace": ns,
            "brain_namespace": "inframind",
            "nodes_ready": nodes_ready,
            "nodes_total": nodes_total,
            "pods_count": pods_count,
            "pods_ready": pods_ready,
            "agents_count": 4,
            "healthy": error is None and (nodes_total > 0 and nodes_ready == nodes_total),
            "error": error,
            "metrics": {
                "cpu": round(cpu, 1) if cpu is not None else 0.0,
                "memory_pressure": round(mem, 4) if mem is not None else 0.0,
                "latency_ms": round(latency_s * 1000.0, 1) if latency_s is not None else 0.0,
                "error_rate": round(err_rate, 4) if err_rate is not None else 0.0,
            },
        }
