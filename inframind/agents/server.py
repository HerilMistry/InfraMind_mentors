import sys
from pathlib import Path
import os
import uuid
import logging
import threading
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import requests
import uvicorn
from fastapi import FastAPI, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from agents.orchestrator.cognitive_state import AtomicAction, ExecutionPlan
from agents.orchestrator.langgraph_flow import create_cognitive_graph
from agents.monitoring_agent.monitoring_subgraph import create_monitoring_subgraph
from agents.root_cause_agent.rca_subgraph import create_rca_subgraph, _fx_traffic
from agents.optimization_agent.optimization_subgraph import create_optimization_subgraph
from agents.recovery_agent.recovery_subgraph import create_recovery_subgraph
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


_status_lock = threading.Lock()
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
    """Build full CognitiveState initialized with the backend demo incident when omitted."""
    signals = raw_signals if raw_signals is not None else _fx_traffic()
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
            "[Recovery]",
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

    _append_log("[Monitoring]", f"Pipeline started for incident {incident_id}")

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

        raw_out = final_state.get("raw_signals") or {}
        selected_plan = _to_plain(final_state.get("selected_plan"))
        root_cause = final_state.get("root_cause_declared")

        with _status_lock:
            pipeline_status.update({
                "status": "done",
                "last_run": incident_id,
                "current_stage": None,
                "result": {
                    "incident_declared": bool(final_state.get("incident_declared")),
                    "risk_score": final_state.get("risk_score"),
                    "ttf_estimate": final_state.get("ttf_estimate"),
                    "active_patterns": list(final_state.get("active_patterns") or []),
                    "root_cause": root_cause if root_cause else None,
                    "causal_graph": _to_plain(final_state.get("causal_graph") or {}),
                    "selected_plan": selected_plan,
                    "validation_status": bool(final_state.get("validation_status")),
                    "dry_run_success": bool(final_state.get("dry_run_success")),
                    "execution_success": bool(final_state.get("execution_success")),
                    "verification_success": bool(final_state.get("verification_success")),
                    "escalation_flag": bool(final_state.get("escalation_flag")),
                    "escalation_reason": final_state.get("escalation_reason"),
                    "consensus_state": final_state.get("consensus_state"),
                    "rca_report": _to_plain(raw_out.get("rca_report")),
                    "opt_report": _to_plain(raw_out.get("opt_report")),
                    "recovery_report": _to_plain(raw_out.get("recovery_report")),
                },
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
    return {"status": "ok", "service": "inframind-orchestrator"}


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
    incident_id = (request.incident_id if request and request.incident_id else str(uuid.uuid4()))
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
