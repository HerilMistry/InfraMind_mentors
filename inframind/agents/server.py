import logging
import os
import threading
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import requests
import uvicorn
from fastapi import BackgroundTasks, FastAPI
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from agents.monitoring_agent.monitoring_subgraph import create_monitoring_subgraph
from agents.optimization_agent.optimization_subgraph import create_optimization_subgraph
from agents.orchestrator.cognitive_state import AtomicAction, ExecutionPlan
from agents.orchestrator.langgraph_flow import create_cognitive_graph
from agents.recovery_agent.recovery_subgraph import create_recovery_subgraph
from agents.root_cause_agent.rca_subgraph import create_rca_subgraph
from agents.shared.cluster_api import ClusterAPI
from agents.shared.fixtures import traffic_surge_incident
from services.inference_service.app.models.dummy_model import predict_label

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("inframind-orchestrator")

app = FastAPI(title="InfraMind Orchestrator", version="1.0.0")


class RunRequest(BaseModel):
    incident_id: Optional[str] = None
    raw_signals: Optional[Dict[str, Any]] = None


class IncidentRequest(BaseModel):
    incident_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    raw_signals: Optional[Dict[str, Any]] = None


class PredictRequest(BaseModel):
    input_text: str = ""


class ApprovalRequest(BaseModel):
    approved: bool
    note: Optional[str] = None


_status_lock = threading.Lock()
_incident_states: Dict[str, Dict[str, Any]] = {}
pipeline_status: Dict[str, Any] = {
    "status": "idle",
    "incident_id": None,
    "last_run": None,
    "current_stage": None,
    "completed_stages": [],
    "logs": [],
    "result": None,
    "error": None,
}


def _pipeline_mode() -> str:
    return os.getenv("PIPELINE_MODE", "fixture").strip().lower()


def _target_namespace() -> str:
    return os.getenv("TARGET_NAMESPACE", "prod").strip() or "prod"


def _to_plain(obj: Any) -> Any:
    """Recursively convert Pydantic models and nested containers to JSON-safe primitives."""
    if hasattr(obj, "model_dump"):
        return _to_plain(obj.model_dump())
    if hasattr(obj, "dict") and callable(obj.dict):
        return _to_plain(obj.dict())
    if isinstance(obj, list):
        return [_to_plain(item) for item in obj]
    if isinstance(obj, tuple):
        return [_to_plain(item) for item in obj]
    if isinstance(obj, dict):
        return {k: _to_plain(v) for k, v in obj.items()}
    return obj


def _now_ts() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def _append_log(tag: str, message: str) -> None:
    with _status_lock:
        pipeline_status["logs"].append((_now_ts(), tag, message))


def build_initial_state(
    incident_id: str,
    raw_signals: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Initialize CognitiveState using fixture or live cluster snapshot based on PIPELINE_MODE."""
    if raw_signals is not None:
        signals = raw_signals
    elif _pipeline_mode() == "live":
        signals = ClusterAPI.snapshot(
            namespace=_target_namespace(),
            service="inference-service",
        )
    else:
        signals = traffic_surge_incident()

    return {
        "incident_id": incident_id,
        "raw_signals": signals,
        "active_patterns": [],
        "ttf_estimate": None,
        "risk_score": None,
        "incident_declared": False,
        "evidence_pool": [],
        "causal_graph": {},
        "active_hypotheses": [],
        "root_cause_declared": None,
        "proposed_strategies": [],
        "ranked_strategies": [],
        "selected_plan": None,
        "validation_status": False,
        "dry_run_success": False,
        "execution_success": False,
        "verification_success": False,
        "escalation_flag": False,
        "escalation_reason": None,
        "consensus_state": None,
    }


def _record_stage_logs(stage_name: str, delta: Dict[str, Any]) -> None:
    """Extract real execution trail messages produced by each LangGraph stage."""
    raw = delta.get("raw_signals") or {}

    if stage_name == "monitoring_subgraph":
        analysis = raw.get("analysis") or {}
        for line in analysis.get("evidence", []):
            _append_log("[Monitoring]", line)
        _append_log(
            "[Monitoring]",
            f"Consensus: risk={delta.get('risk_score')}, ttf={delta.get('ttf_estimate')}, "
            f"incident_declared={delta.get('incident_declared')}",
        )
    elif stage_name == "rca_subgraph":
        rca = raw.get("rca") or {}
        for line in rca.get("trail", []):
            _append_log("[RCA]", line)
        _append_log(
            "[RCA]",
            f"Consensus: root_cause={delta.get('root_cause_declared')}",
        )
    elif stage_name == "optimization_subgraph":
        opt_report = raw.get("opt_report") or {}
        opt = raw.get("opt") or {}
        trail = opt_report.get("trail") or opt.get("trail") or []
        for line in trail:
            _append_log("[Optimization]", line)
        plan = delta.get("selected_plan")
        sid = plan.get("strategy_id") if isinstance(plan, dict) else getattr(plan, "strategy_id", None)
        _append_log(
            "[Optimization]",
            f"Consensus: selected_plan={sid}, safety={opt_report.get('safety')}, cost={opt_report.get('cost')}",
        )
    elif stage_name == "recovery_subgraph":
        rec_report = raw.get("recovery_report") or {}
        rec = raw.get("recovery") or {}
        trail = rec_report.get("trail") or rec.get("trail") or []
        for line in trail:
            _append_log("[Recovery]", line)
        _append_log(
            "[Recovery]",
            f"Consensus: execution_success={delta.get('execution_success')}, "
            f"verification_success={delta.get('verification_success')}, "
            f"consensus_state={delta.get('consensus_state')}",
        )
    elif stage_name == "hitl":
        _append_log(
            "[HITL]",
            f"HITL Escalation triggered: {delta.get('escalation_reason') or 'Operator review required'}",
        )


def _next_stage_after(stage_name: str, state: Dict[str, Any]) -> Optional[str]:
    if state.get("escalation_flag") and stage_name != "hitl":
        return "hitl"
    if stage_name == "monitoring_subgraph":
        return "rca_subgraph" if state.get("incident_declared") else None
    if stage_name == "rca_subgraph":
        return "optimization_subgraph" if state.get("root_cause_declared") else None
    if stage_name == "optimization_subgraph":
        return "recovery_subgraph" if state.get("selected_plan") else None
    return None


def _summarize_result(state: Dict[str, Any]) -> Dict[str, Any]:
    raw_out = state.get("raw_signals") or {}
    root_cause = state.get("root_cause_declared")
    return {
        "incident_declared": bool(state.get("incident_declared")),
        "risk_score": state.get("risk_score"),
        "ttf_estimate": state.get("ttf_estimate"),
        "active_patterns": list(state.get("active_patterns") or []),
        "root_cause": root_cause if root_cause else None,
        "causal_graph": _to_plain(state.get("causal_graph") or {}),
        "selected_plan": _to_plain(state.get("selected_plan")),
        "validation_status": bool(state.get("validation_status")),
        "dry_run_success": bool(state.get("dry_run_success")),
        "execution_success": bool(state.get("execution_success")),
        "verification_success": bool(state.get("verification_success")),
        "escalation_flag": bool(state.get("escalation_flag")),
        "escalation_reason": state.get("escalation_reason"),
        "consensus_state": state.get("consensus_state"),
        "rca_report": _to_plain(raw_out.get("rca_report")),
        "opt_report": _to_plain(raw_out.get("opt_report")),
        "recovery_report": _to_plain(raw_out.get("recovery_report")),
    }


def run_pipeline(incident_id: str, raw_signals: Optional[Dict[str, Any]] = None) -> None:
    with _status_lock:
        pipeline_status.update({
            "status": "running",
            "incident_id": incident_id,
            "current_stage": "monitoring_subgraph",
            "completed_stages": [],
            "logs": [],
            "error": None,
            "result": None,
        })

    _append_log("[Monitoring]", f"Pipeline started for incident {incident_id} (mode={_pipeline_mode()})")

    try:
        graph = create_cognitive_graph()
        initial_state = build_initial_state(incident_id, raw_signals)
        final_state: Dict[str, Any] = dict(initial_state)

        for chunk in graph.stream(initial_state, stream_mode="updates"):
            if not isinstance(chunk, dict):
                continue
            for stage_name, delta in chunk.items():
                if isinstance(delta, dict):
                    final_state.update(delta)
                    _record_stage_logs(stage_name, delta)
                next_stage = _next_stage_after(stage_name, final_state)
                with _status_lock:
                    if stage_name not in pipeline_status["completed_stages"]:
                        pipeline_status["completed_stages"].append(stage_name)
                    pipeline_status["current_stage"] = next_stage

        summary = _summarize_result(final_state)
        with _status_lock:
            _incident_states[incident_id] = final_state
            pipeline_status.update({
                "status": "done",
                "last_run": incident_id,
                "current_stage": None,
                "result": summary,
            })

    except Exception as e:
        logger.exception("Pipeline failed")
        _append_log("[Recovery]", f"Pipeline error: {e}")
        with _status_lock:
            pipeline_status.update({
                "status": "error",
                "current_stage": None,
                "error": str(e),
            })


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "inframind-orchestrator",
        "mode": _pipeline_mode(),
        "namespace": _target_namespace(),
    }


@app.get("/cluster")
def cluster():
    mode = _pipeline_mode()
    ns = _target_namespace()
    if mode == "live":
        return ClusterAPI.cluster_overview(namespace=ns)

    fx = traffic_surge_incident()
    pods = (fx.get("k8s") or {}).get("pods", [])
    nodes = {p.get("node") for p in pods if p.get("node")}
    with _status_lock:
        current_status = pipeline_status.get("status")
        current_res = pipeline_status.get("result") or {}

    if current_status == "done" and current_res.get("verification_success"):
        metrics = {
            "cpu": 41.0,
            "memory_pressure": 0.48,
            "latency_ms": 22.0,
            "error_rate": 0.0,
        }
        healthy = True
    elif current_status in ("triggered", "running") or current_res.get("escalation_flag"):
        fx_metrics = fx.get("metrics") or {}
        metrics = {
            "cpu": float(fx_metrics.get("cpu", 62.0)),
            "memory_pressure": float(fx_metrics.get("memory_pressure", 0.97)),
            "latency_ms": 340.0,
            "error_rate": 0.12,
        }
        healthy = False
    else:
        metrics = {
            "cpu": 40.0,
            "memory_pressure": 0.45,
            "latency_ms": 18.0,
            "error_rate": 0.01,
        }
        healthy = True

    return {
        "mode": "fixture",
        "namespace": (fx.get("k8s") or {}).get("namespace", ns),
        "brain_namespace": "inframind",
        "nodes_ready": len(nodes) or 1,
        "nodes_total": len(nodes) or 1,
        "pods_count": len(pods),
        "pods_ready": len([p for p in pods if p.get("ready")]),
        "agents_count": 4,
        "healthy": healthy,
        "metrics": metrics,
    }


@app.get("/status")
def status():
    with _status_lock:
        return {
            **pipeline_status,
            "completed_stages": list(pipeline_status["completed_stages"]),
            "logs": list(pipeline_status["logs"]),
        }


@app.post("/run")
def trigger_pipeline(background_tasks: BackgroundTasks, request: Optional[RunRequest] = None):
    incident_id = request.incident_id if (request and request.incident_id) else str(uuid.uuid4())
    raw_signals = request.raw_signals if request else None

    with _status_lock:
        pipeline_status.update({
            "status": "triggered",
            "incident_id": incident_id,
            "current_stage": "monitoring_subgraph",
            "completed_stages": [],
            "logs": [],
            "result": None,
            "error": None,
        })

    background_tasks.add_task(run_pipeline, incident_id, raw_signals)

    return {
        "message": "Pipeline triggered",
        "incident_id": incident_id,
    }


@app.post("/approve/{incident_id}")
def approve_incident(incident_id: str, request: ApprovalRequest):
    with _status_lock:
        state = _incident_states.get(incident_id)
        if state is None and pipeline_status.get("incident_id") != incident_id:
            return JSONResponse(
                content={"status": "error", "message": f"Unknown incident_id: {incident_id}"},
                status_code=404,
            )

    if not request.approved:
        _append_log(
            "[HITL]",
            f"Operator REJECTED incident {incident_id}" + (f": {request.note}" if request.note else ""),
        )
        with _status_lock:
            if state is not None:
                state["escalation_flag"] = True
                state["consensus_state"] = "rejected_by_operator"
            if pipeline_status.get("incident_id") == incident_id and pipeline_status.get("result"):
                pipeline_status["result"]["escalation_flag"] = True
                pipeline_status["result"]["consensus_state"] = "rejected_by_operator"
            snapshot = {
                **pipeline_status,
                "completed_stages": list(pipeline_status["completed_stages"]),
                "logs": list(pipeline_status["logs"]),
            }
        return {"status": "rejected", "incident_id": incident_id, "pipeline_status": snapshot}

    _append_log(
        "[HITL]",
        f"Operator APPROVED incident {incident_id}" + (f": {request.note}" if request.note else ""),
    )

    if state is not None and state.get("selected_plan") and not state.get("execution_success"):
        rec_graph = create_recovery_subgraph()
        rec_out = rec_graph.invoke(dict(state))
        if isinstance(rec_out, dict):
            state.update(rec_out)
            _record_stage_logs("recovery_subgraph", rec_out)
        with _status_lock:
            if "recovery_subgraph" not in pipeline_status["completed_stages"]:
                pipeline_status["completed_stages"].append("recovery_subgraph")
            state["escalation_flag"] = False
            state["consensus_state"] = "approved_and_resolved" if state.get("verification_success") else "approved_recovery_failed"
            _incident_states[incident_id] = state
            if pipeline_status.get("incident_id") == incident_id:
                pipeline_status["result"] = _summarize_result(state)
            snapshot = {
                **pipeline_status,
                "completed_stages": list(pipeline_status["completed_stages"]),
                "logs": list(pipeline_status["logs"]),
            }
        return {"status": "approved", "incident_id": incident_id, "pipeline_status": snapshot}

    with _status_lock:
        if state is not None:
            state["escalation_flag"] = False
            state["consensus_state"] = "approved_by_operator"
        if pipeline_status.get("incident_id") == incident_id and pipeline_status.get("result"):
            pipeline_status["result"]["escalation_flag"] = False
            pipeline_status["result"]["consensus_state"] = "approved_by_operator"
        snapshot = {
            **pipeline_status,
            "completed_stages": list(pipeline_status["completed_stages"]),
            "logs": list(pipeline_status["logs"]),
        }
    return {"status": "approved", "incident_id": incident_id, "pipeline_status": snapshot}


@app.post("/monitor")
def monitor(request: IncidentRequest):
    try:
        graph = create_monitoring_subgraph()
        initial_state = build_initial_state(request.incident_id, request.raw_signals)
        result = graph.invoke(initial_state)
        return {"status": "success", "result": _to_plain(result)}
    except Exception as e:
        logger.error(f"Monitoring error: {e}")
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/rca")
def rca(request: IncidentRequest):
    try:
        graph = create_rca_subgraph()
        initial_state = build_initial_state(request.incident_id, request.raw_signals)
        initial_state["incident_declared"] = True
        result = graph.invoke(initial_state)
        return {"status": "success", "result": _to_plain(result)}
    except Exception as e:
        logger.error(f"RCA error: {e}")
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/optimize")
def optimize(request: IncidentRequest):
    try:
        state = build_initial_state(request.incident_id, request.raw_signals)
        state["incident_declared"] = True
        if not state["raw_signals"].get("rca_report"):
            rca_graph = create_rca_subgraph()
            state = rca_graph.invoke(state)
        opt_graph = create_optimization_subgraph()
        result = opt_graph.invoke(state)
        return {"status": "success", "result": _to_plain(result)}
    except Exception as e:
        logger.error(f"Optimization error: {e}")
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/recover")
def recover(request: IncidentRequest):
    try:
        graph = create_recovery_subgraph()
        state = build_initial_state(request.incident_id, request.raw_signals)
        state["selected_plan"] = ExecutionPlan(
            strategy_id="strat-scale",
            actions=[
                AtomicAction(
                    action_type="SCALE_UP",
                    target="inference-service",
                    parameters={"action": "scale_out", "current": 3, "replicas": 5},
                )
            ],
            safety_score=0.95,
            cost_estimate=15.0,
        )
        result = graph.invoke(state)
        return {"status": "success", "result": _to_plain(result)}
    except Exception as e:
        logger.error(f"Recovery error: {e}")
        return JSONResponse(content={"status": "error", "message": str(e)}, status_code=500)


@app.post("/predict")
def predict(request: PredictRequest):
    inference_url = os.getenv("INFERENCE_URL", "").strip().rstrip("/")
    if inference_url:
        try:
            resp = requests.post(
                f"{inference_url}/predict",
                json={"input_text": request.input_text},
                timeout=5,
            )
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.RequestException as e:
            logger.error(f"Upstream inference service error: {e}")
            return JSONResponse(
                content={"status": "error", "message": f"Inference service error: {e}"},
                status_code=502,
            )

    prediction = predict_label(request.input_text)
    return {
        "prediction": prediction,
        "source": "services.inference_service.app.models.dummy_model",
    }


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    uvicorn.run("agents.server:app", host="0.0.0.0", port=port, reload=False)
