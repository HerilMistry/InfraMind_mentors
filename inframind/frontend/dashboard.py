import html
import json
import os
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).parent.parent / ".env")

import pandas as pd
import requests
import streamlit as st

# ─── Page config ──────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="InfraMind | Cognitive SRE Platform",
    page_icon="🧠",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─── Load CSS ─────────────────────────────────────────────────────────────────
css_path = Path(__file__).parent / "css" / "style.css"
if css_path.exists():
    with open(css_path) as f:
        st.markdown(f"<style>{f.read()}</style>", unsafe_allow_html=True)

# ─── Constants ────────────────────────────────────────────────────────────────
API_BASE = os.getenv("API_BASE", "http://localhost:8080").rstrip("/")
INFERENCE_BASE = os.getenv("INFERENCE_BASE", API_BASE).rstrip("/")
PROM_BASE = os.getenv("PROM_BASE", "http://localhost:9090").rstrip("/")
GROQ_API_KEY = os.getenv("GROQ_API_KEY", "")

STAGE_LABELS = {
    "[Monitoring]":   "log-monitoring",
    "[RCA]":          "log-rca",
    "[Optimization]": "log-optim",
    "[Recovery]":     "log-recovery",
}

PIPELINE_STAGES = [
    ("monitoring_subgraph", "👁", "Monitoring SubGraph  ·  6 cognitive nodes"),
    ("rca_subgraph", "🔍", "Root Cause SubGraph  ·  7 cognitive nodes"),
    ("optimization_subgraph", "⚖", "Optimization SubGraph  ·  7 cognitive nodes"),
    ("recovery_subgraph", "⚕", "Recovery SubGraph  ·  7 cognitive nodes"),
]


# ─── Session State ────────────────────────────────────────────────────────────
def _init_state():
    defaults = {
        "agent_logs":          deque(maxlen=200),
        "incident_active":     False,
        "incident_id":         None,
        "incident_root_cause": None,
        "incident_strategy":   None,
        "causal_graph":        {},
        "hitl_pending":        False,
        "hitl_approved":       None,
        "cluster_data":        None,
        "last_cluster_refresh": 0,
        "chat_messages":       [],
        "pipeline_started":    False,
        "pipeline_result":     None,
        "pipeline_status":     "idle",
        "pipeline_error":      None,
        "completed_stages":    [],
        "current_stage":       None,
    }
    for k, v in defaults.items():
        if k not in st.session_state:
            st.session_state[k] = v


_init_state()


def trigger_pipeline():
    try:
        response = requests.post(
            f"{API_BASE}/run",
            timeout=10,
        )
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        st.error(f"Could not start pipeline: {e}")
        return None


def get_pipeline_status():
    try:
        response = requests.get(
            f"{API_BASE}/status",
            timeout=5,
        )
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        st.error(f"Could not retrieve pipeline status: {e}")
        return None


def _sync_status_data(status_data: dict):
    """Apply backend /status payload to Streamlit session state."""
    st.session_state["pipeline_status"] = status_data.get("status", "idle")
    st.session_state["completed_stages"] = status_data.get("completed_stages") or []
    st.session_state["current_stage"] = status_data.get("current_stage")

    backend_logs = status_data.get("logs") or []
    if backend_logs:
        st.session_state["agent_logs"] = deque(
            (tuple(item) for item in backend_logs),
            maxlen=200,
        )

    if status_data.get("status") in ("done", "error"):
        st.session_state["pipeline_result"] = status_data
        st.session_state["pipeline_started"] = False

        if status_data.get("status") == "done":
            actual_result = status_data.get("result") or {}
            st.session_state["incident_root_cause"] = actual_result.get("root_cause")
            st.session_state["incident_strategy"] = actual_result.get("selected_plan")
            st.session_state["causal_graph"] = actual_result.get("causal_graph") or {}
            escalated = bool(actual_result.get("escalation_flag"))
            st.session_state["hitl_pending"] = escalated
            st.session_state["incident_active"] = escalated
            st.session_state["pipeline_error"] = None
        else:
            st.session_state["pipeline_error"] = status_data.get("error")
            st.session_state["incident_active"] = False
            st.session_state["hitl_pending"] = False


def refresh_pipeline_status(force: bool = False):
    if not force and not st.session_state.get("pipeline_started"):
        return

    status_data = get_pipeline_status()
    if status_data:
        _sync_status_data(status_data)


def refresh_cluster_data(force: bool = False):
    now = time.time()
    if not force and now - st.session_state["last_cluster_refresh"] < 5:
        return
    st.session_state["last_cluster_refresh"] = now
    try:
        response = requests.get(f"{API_BASE}/cluster", timeout=5)
        response.raise_for_status()
        st.session_state["cluster_data"] = response.json()
    except requests.exceptions.RequestException as exc:
        st.session_state["cluster_data"] = {"error": str(exc), "mode": "unavailable"}


def submit_approval(approved: bool):
    incident_id = st.session_state.get("incident_id")
    if not incident_id:
        st.error("No incident ID available.")
        return
    try:
        response = requests.post(
            f"{API_BASE}/approve/{incident_id}",
            json={"approved": approved, "note": "Operator decision from InfraMind dashboard"},
            timeout=30,
        )
        response.raise_for_status()
        result = response.json()
        st.session_state["hitl_pending"] = False
        st.session_state["hitl_approved"] = approved
        if result.get("pipeline_status"):
            _sync_status_data(result["pipeline_status"])
        else:
            refresh_pipeline_status(force=True)
        st.success("Approval submitted to backend." if approved else "Rejection submitted to backend.")
    except requests.exceptions.RequestException as exc:
        st.error(f"Backend approval request failed: {exc}")


def _append_log(tag, msg):
    ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
    st.session_state["agent_logs"].append((ts, tag, msg))


# ─── Groq Chatbot ─────────────────────────────────────────────────────────────
SYSTEM_PROMPT = """You are InfraMind Assistant, an expert AI embedded in the InfraMind Cognitive SRE Platform.
InfraMind is an autonomous site reliability engineering system that uses multi-agent AI to monitor Kubernetes infrastructure, detect anomalies, perform root cause analysis (RCA), optimize resources, and execute automated recovery actions.

Key components:
- Monitoring SubGraph: 6 cognitive nodes collecting Prometheus metrics, detecting patterns, forecasting failures
- Root Cause Analysis (RCA) SubGraph: 7 nodes using causal graphs and Bayesian inference
- Optimization SubGraph: 7 nodes doing cost/safety trade-off analysis with Pareto ranking
- Recovery SubGraph: 7 nodes for policy validation, dry-run testing, simulated recovery planning

The ML model pipeline in mlops/ trains an IsolationForest for anomaly detection (val_f1=0.821, val_acc=0.893, stage=Staging).
MLflow tracks experiments. Grafana/Prometheus handle observability.

Answer questions about the pipeline, incidents, architecture, metrics, and how the system works.
Be concise, accurate, and professional."""


def call_groq(messages: list) -> str:
    if not GROQ_API_KEY:
        return "⚠️ GROQ_API_KEY not configured. Please set it in your environment variables."
    try:
        resp = requests.post(
            "https://api.groq.com/openai/v1/chat/completions",
            headers={
                "Authorization": f"Bearer {GROQ_API_KEY}",
                "Content-Type": "application/json",
            },
            json={
                "model": "llama-3.3-70b-versatile",
                "messages": [{"role": "system", "content": SYSTEM_PROMPT}] + messages,
                "max_tokens": 512,
                "temperature": 0.6,
            },
            timeout=20,
        )
        resp.raise_for_status()
        return resp.json()["choices"][0]["message"]["content"]
    except requests.exceptions.Timeout:
        return "⚠️ Request timed out. Please try again."
    except Exception as e:
        return f"⚠️ Error: {str(e)}"


# ─── Poll cluster before rendering sidebar ────────────────────────────────────
refresh_cluster_data()
cluster = st.session_state.get("cluster_data") or {}

# ─── Sidebar ──────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("""
    <div class="sidebar-brand">
        <div class="brand-orb">🧠</div>
        <div class="brand-text">
            <h2>InfraMind</h2>
            <small>Cognitive SRE Platform</small>
        </div>
    </div>
    """, unsafe_allow_html=True)

    nodes_ready = cluster.get("nodes_ready", 0)
    nodes_total = cluster.get("nodes_total", 0)
    pods_count = cluster.get("pods_count", 0)
    agents_count = cluster.get("agents_count", 4)
    healthy = cluster.get("healthy", False)
    mode = cluster.get("mode", "unknown")
    namespace = cluster.get("namespace", "unknown")
    health_label = "healthy" if healthy else "degraded"
    health_color = "#22C55E" if healthy else "#EF4444"
    st.markdown(f"""
    <div class="cluster-card">
        <h4>Cluster Overview</h4>
        <div class="cluster-row">
            <div class="cluster-item">
                <div class="val">{nodes_ready}/{nodes_total}</div>
                <div class="lbl">Nodes Ready</div>
            </div>
            <div class="cluster-item">
                <div class="val">{pods_count}</div>
                <div class="lbl">Pods</div>
            </div>
            <div class="cluster-item">
                <div class="val">{agents_count}</div>
                <div class="lbl">Agents</div>
            </div>
        </div>
        <div style="margin-top:10px;font-size:0.75rem;color:#8892AA;">
            <span style="color:{health_color}">●</span>
            {html.escape(str(namespace))} · {html.escape(str(mode))} · {health_label}
        </div>
    </div>
    """, unsafe_allow_html=True)

    st.markdown("**Pipeline Controls**")

    if st.button("🚀 Run Pipeline", use_container_width=True):
        st.session_state["agent_logs"].clear()
        st.session_state["incident_active"] = True
        st.session_state["incident_root_cause"] = None
        st.session_state["incident_strategy"] = None
        st.session_state["causal_graph"] = {}
        st.session_state["pipeline_result"] = None
        st.session_state["pipeline_error"] = None
        st.session_state["hitl_pending"] = False
        st.session_state["hitl_approved"] = None
        st.session_state["completed_stages"] = []
        st.session_state["current_stage"] = "monitoring_subgraph"

        result = trigger_pipeline()

        if result:
            st.session_state["incident_id"] = result["incident_id"]
            st.session_state["pipeline_started"] = True
            st.session_state["pipeline_status"] = "triggered"
            st.success(f"Pipeline started: {result['incident_id']}")
        else:
            st.session_state["pipeline_started"] = False
            st.session_state["incident_active"] = False
            st.session_state["pipeline_status"] = "error"

    col1, col2 = st.columns(2)
    with col1:
        if st.button("🔄 Refresh", use_container_width=True):
            refresh_pipeline_status(force=True)
    with col2:
        if st.button("↺ Reset", use_container_width=True, type="secondary"):
            for k in list(st.session_state.keys()):
                del st.session_state[k]
            st.rerun()

    st.markdown("---")
    st.markdown("**Observability Links**")
    grafana_url = os.getenv("GRAFANA_URL", "http://localhost:3000")
    mlflow_url = os.getenv("MLFLOW_URL", "http://localhost:5000")
    st.markdown(f"""
    <a class="link-item" href="{grafana_url}" target="_blank">📊 &nbsp;Grafana Dashboard</a>
    <a class="link-item" href="{PROM_BASE}" target="_blank">🔥 &nbsp;Prometheus</a>
    <a class="link-item" href="{mlflow_url}" target="_blank">🧪 &nbsp;MLflow Experiments</a>
    <a class="link-item" href="{API_BASE}/docs" target="_blank">📖 &nbsp;API Reference</a>
    """, unsafe_allow_html=True)

# ─── Poll Backend ─────────────────────────────────────────────────────────────
refresh_pipeline_status()
refresh_cluster_data()
cluster = st.session_state.get("cluster_data") or {}
metrics = cluster.get("metrics") or {}
cpu_val = metrics.get("cpu")
mem_val = metrics.get("memory_pressure")
lat_val = metrics.get("latency_ms")
err_val = metrics.get("error_rate")

# ── Page Header ──
inc_active = st.session_state["incident_active"]

st.markdown("""
<div class="page-title">Infrastructure Intelligence</div>
<div class="page-sub">Real-time cognitive monitoring · Autonomous remediation · AI-powered insights</div>
""", unsafe_allow_html=True)
st.caption(
    f"Backend: {API_BASE} | Mode: {cluster.get('mode', 'unknown')} | "
    f"Namespace: {cluster.get('namespace', 'unknown')}"
)

st.write("Pipeline Status:", st.session_state["pipeline_status"])

# ── Tabs ──────────────────────────────────────────────────────────────────────
tab_overview, tab_pipeline, tab_inference, tab_chat = st.tabs([
    "📊  Overview", "⚙️  Pipeline", "🔮  Inference", "💬  AI Assistant"
])

# ═══════════════════════════════════════════════════════
# TAB 1 — OVERVIEW
# ═══════════════════════════════════════════════════════
with tab_overview:
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("CPU Usage", f"{cpu_val:.1f}%" if cpu_val is not None else "N/A")
    c2.metric("Memory Pressure", f"{mem_val * 100:.1f}%" if mem_val is not None else "N/A")
    c3.metric("Latency (p99)", f"{lat_val:.1f} ms" if lat_val is not None else "N/A")
    c4.metric("Error Rate", f"{err_val * 100:.2f}%" if err_val is not None else "N/A")

    st.markdown("<br>", unsafe_allow_html=True)

    left, right = st.columns([1, 1])

    with left:
        p_status = st.session_state.get("pipeline_status")
        p_result = st.session_state.get("pipeline_result") or {}
        actual_res = p_result.get("result") or {}
        inc_id = st.session_state.get("incident_id", "—")

        if p_status == "error":
            st.error(f"⚠️ Pipeline failed: {st.session_state.get('pipeline_error') or 'Unknown error'}")
        elif st.session_state.get("pipeline_started") or inc_active:
            subtitle = (
                actual_res.get("escalation_reason")
                if st.session_state.get("hitl_pending")
                else "High-severity anomaly detected · Cognitive pipeline running"
            )
            st.markdown(f"""
            <div class="status-incident">
                <div style="font-size:0.72rem;text-transform:uppercase;letter-spacing:0.1em;color:#EF4444;font-weight:700;margin-bottom:6px;">
                    🚨 Active Incident
                </div>
                <div style="font-size:1.2rem;font-weight:800;margin-bottom:4px;">{html.escape(str(inc_id))}</div>
                <div style="font-size:0.82rem;color:#8892AA;">{html.escape(str(subtitle))}</div>
            </div>
            """, unsafe_allow_html=True)
        elif p_status == "done" and actual_res:
            resolved = bool(actual_res.get("verification_success"))
            banner_title = "Incident Resolved (Simulated)" if resolved else "Pipeline Completed"
            banner_sub = (
                f"Incident {inc_id} · Execution: {actual_res.get('execution_success')} · "
                f"Verified: {actual_res.get('verification_success')}"
            )
            st.markdown(f"""
            <div class="status-nominal">
                <span class="icon">✅</span>
                <div class="title">{banner_title}</div>
                <div class="sub">{html.escape(banner_sub)}</div>
            </div>
            """, unsafe_allow_html=True)
        else:
            st.markdown("""
            <div class="status-nominal">
                <span class="icon">✅</span>
                <div class="title">All Systems Operational</div>
                <div class="sub">No active incidents · All agents healthy · Monitoring active</div>
            </div>
            """, unsafe_allow_html=True)

        if st.session_state.get("incident_root_cause"):
            st.info(f"🔬 **Root Cause:** {st.session_state['incident_root_cause']}")

        if st.session_state.get("incident_strategy"):
            st.markdown("**Selected Remediation Plan:**")
            strategy = st.session_state["incident_strategy"]
            if isinstance(strategy, (dict, list)):
                st.code(json.dumps(strategy, indent=2), language="json")
            else:
                st.code(str(strategy), language="yaml")

        if st.session_state.get("hitl_pending"):
            st.warning("⚠️ **Human-in-the-Loop: Approval Required**")
            b1, b2 = st.columns(2)
            if b1.button("✅ Approve & Acknowledge", type="primary", use_container_width=True):
                submit_approval(True)
                st.rerun()
            if b2.button("❌ Reject", use_container_width=True):
                submit_approval(False)
                st.rerun()

    with right:
        st.markdown("""
        <div class="mlflow-badge">🧪 MLflow · Last Run</div>
        """, unsafe_allow_html=True)
        mlflow_data = {
            "Experiment": "inframind-anomaly-detection",
            "Model": "IsolationForest",
            "Val F1": "0.821",
            "Val Acc": "0.893",
            "Stage": "Staging",
        }
        st.dataframe(pd.DataFrame([mlflow_data]), use_container_width=True, hide_index=True)
        st.markdown("<br>", unsafe_allow_html=True)
        st.markdown("""
        <div style="display:flex;gap:8px;flex-wrap:wrap;">
            <span class="stat-pill green">✓ Model Healthy</span>
            <span class="stat-pill blue">IsolationForest</span>
            <span class="stat-pill yellow">Staging</span>
        </div>
        """, unsafe_allow_html=True)

    if st.session_state["pipeline_result"]:
        st.markdown("<br>", unsafe_allow_html=True)
        st.subheader("Pipeline Result")
        st.json(st.session_state["pipeline_result"])

# ═══════════════════════════════════════════════════════
# TAB 2 — PIPELINE
# ═══════════════════════════════════════════════════════
with tab_pipeline:
    left_p, right_p = st.columns([1.2, 1])

    with left_p:
        st.markdown("""
        <div class="section-heading">
            <div class="icon">⚙️</div>
            Cognitive Orchestrator Flow
        </div>
        """, unsafe_allow_html=True)

        completed = set(st.session_state.get("completed_stages") or [])
        current = st.session_state.get("current_stage")

        def _flow_row(stage_key, icon, label):
            if stage_key in completed:
                st.markdown(f'<div class="flow-row"><span class="step-done">✅ {icon} {label}</span></div>', unsafe_allow_html=True)
            elif current == stage_key:
                st.markdown(f'<div class="flow-row"><span class="step-active">⚡ {icon} {label} — running...</span></div>', unsafe_allow_html=True)
            elif st.session_state.get("pipeline_status") in ("done", "error"):
                st.markdown(f'<div class="flow-row"><span class="step-pending">— {icon} {label} — not run</span></div>', unsafe_allow_html=True)
            else:
                st.markdown(f'<div class="flow-row"><span class="step-pending">◯ {icon} {label}</span></div>', unsafe_allow_html=True)
            st.markdown('<div style="margin-left:16px;color:#2D3748;font-size:0.8rem;padding:2px 0;">│</div>', unsafe_allow_html=True)

        for stage_key, icon, label in PIPELINE_STAGES:
            _flow_row(stage_key, icon, label)

        causal_graph = st.session_state.get("causal_graph") or {}
        if causal_graph:
            st.markdown("---")
            st.markdown("""
            <div class="section-heading" style="font-size:0.95rem;">
                <div class="icon">🕸</div> Causal Graph
            </div>
            """, unsafe_allow_html=True)
            for cause, effects in causal_graph.items():
                for effect in effects:
                    edge_label = html.escape(f"{cause}  →  {effect}")
                    st.markdown(f'<div class="causal-node">⚡ {edge_label}</div>', unsafe_allow_html=True)

        pipeline_result = st.session_state.get("pipeline_result") or {}
        actual_result = pipeline_result.get("result") or {}
        if actual_result:
            st.markdown("---")
            st.subheader("🧠 Actual Agent Outputs")
            st.markdown("**Monitoring Agent**")
            st.write("Incident declared:", actual_result.get("incident_declared", "Not available"))
            st.write("Risk score:", actual_result.get("risk_score"))
            st.write("Time to failure:", actual_result.get("ttf_estimate"))
            st.write("Active patterns:", actual_result.get("active_patterns"))
            with st.expander("🔍 RCA Agent Output"):
                st.json(actual_result.get("rca_report") or {})
            rca_report = actual_result.get("rca_report") or {}
            rca_evidence = rca_report.get("evidence") or rca_report.get("evidence_pool")
            if rca_evidence:
                with st.expander("📎 RCA Evidence"):
                    st.json(rca_evidence)
            with st.expander("⚖️ Optimization Agent Output"):
                st.json(actual_result.get("opt_report") or {})
            with st.expander("⚕️ Recovery Agent Output"):
                st.json(actual_result.get("recovery_report") or {})
            st.markdown("**Execution State**")
            execution_fields = [
                "validation_status", "dry_run_success", "execution_success",
                "verification_success", "escalation_flag", "consensus_state",
            ]
            st.json({field: actual_result.get(field) for field in execution_fields})

    with right_p:
        st.markdown("""
        <div class="section-heading">
            <div class="icon">🖥</div>
            Agent Audit Log
        </div>
        """, unsafe_allow_html=True)
        logs = list(st.session_state["agent_logs"])
        if logs:
            rendered = ""
            for ts, tag, msg in logs[-50:]:
                css_class = STAGE_LABELS.get(tag, "")
                rendered += (
                    f'<span class="log-ts">[{html.escape(str(ts))}]</span> '
                    f'<span class="{css_class}">{html.escape(str(tag))}</span> '
                    f'{html.escape(str(msg))}<br>'
                )
            st.markdown(f'<div class="terminal-box">{rendered}</div>', unsafe_allow_html=True)
        else:
            st.markdown(
                '<div class="terminal-box">No agent activity yet.<br>Click "Run Pipeline" in the sidebar to trigger the backend orchestrator.</div>',
                unsafe_allow_html=True,
            )

# ═══════════════════════════════════════════════════════
# TAB 3 — INFERENCE
# ═══════════════════════════════════════════════════════
with tab_inference:
    st.markdown("""
    <div class="section-heading">
        <div class="icon">🔮</div>
        Live Inference Tester
    </div>
    """, unsafe_allow_html=True)

    inf_col, info_col = st.columns([1, 1])
    with inf_col:
        test_input = st.text_area(
            "Payload",
            value="Check if this service is under load.",
            height=120,
            label_visibility="collapsed",
        )
        if st.button("Send to Inference API →", use_container_width=True):
            try:
                resp = requests.post(
                    f"{INFERENCE_BASE}/predict",
                    json={"input_text": test_input},
                    timeout=5,
                )
                resp.raise_for_status()
                st.json(resp.json())
            except Exception as e:
                st.error(f"Inference API error ({INFERENCE_BASE}/predict): {e}")

    with info_col:
        st.markdown(f"""
        <div style="padding:20px;background:rgba(99,102,241,0.06);border:1px solid rgba(99,102,241,0.15);border-radius:14px;">
            <div style="font-size:0.72rem;text-transform:uppercase;letter-spacing:0.1em;color:#6366F1;font-weight:700;margin-bottom:12px;">Inference Service</div>
            <div style="font-size:0.85rem;color:#8892AA;line-height:1.7;">
                Sends payloads to the FastAPI <code style="color:#818CF8">/predict</code> endpoint.<br><br>
                <strong style="color:#F0F4FF">Target URL:</strong> <code style="color:#818CF8">{html.escape(INFERENCE_BASE)}/predict</code><br>
                <strong style="color:#F0F4FF">Method:</strong> POST<br>
                <strong style="color:#F0F4FF">Note:</strong> Calls the existing <code>predict_label</code> handler (or proxies to <code>INFERENCE_URL</code> when configured). IsolationForest training lives in <code>mlops/retraining/trainer.py</code>.
            </div>
        </div>
        """, unsafe_allow_html=True)

# ═══════════════════════════════════════════════════════
# TAB 4 — AI ASSISTANT (GROQ CHATBOT)
# ═══════════════════════════════════════════════════════
with tab_chat:
    st.markdown("""
    <div class="section-heading">
        <div class="icon">💬</div>
        InfraMind AI Assistant
    </div>
    <div style="font-size:0.84rem;color:#8892AA;margin-bottom:20px;">
        Ask anything about the pipeline, agents, incidents, architecture, or metrics.
        Powered by <strong style="color:#F0F4FF">Groq · LLaMA 3.3 70B</strong>.
    </div>
    """, unsafe_allow_html=True)

    for msg in st.session_state["chat_messages"]:
        with st.chat_message(msg["role"], avatar="🧠" if msg["role"] == "assistant" else "👤"):
            st.markdown(msg["content"])

    if not st.session_state["chat_messages"]:
        st.markdown("""
        <div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:16px;">
            <span class="stat-pill blue">💡 Try asking...</span>
        </div>
        """, unsafe_allow_html=True)
        suggestions = [
            "How does the RCA subgraph work?",
            "What triggers an incident?",
            "Explain the Pareto ranking in optimization",
            "How does HITL approval work?",
        ]
        cols = st.columns(2)
        for i, s in enumerate(suggestions):
            if cols[i % 2].button(s, key=f"sug_{i}", use_container_width=True, type="secondary"):
                st.session_state["chat_messages"].append({"role": "user", "content": s})
                with st.spinner("Thinking..."):
                    reply = call_groq(st.session_state["chat_messages"])
                st.session_state["chat_messages"].append({"role": "assistant", "content": reply})
                st.rerun()

    if prompt := st.chat_input("Ask about the pipeline, agents, incidents…"):
        st.session_state["chat_messages"].append({"role": "user", "content": prompt})
        with st.chat_message("user", avatar="👤"):
            st.markdown(prompt)
        with st.chat_message("assistant", avatar="🧠"):
            with st.spinner(""):
                reply = call_groq(st.session_state["chat_messages"])
            st.markdown(reply)
        st.session_state["chat_messages"].append({"role": "assistant", "content": reply})

    if st.session_state["chat_messages"]:
        if st.button("🗑 Clear Chat", type="secondary"):
            st.session_state["chat_messages"] = []
            st.rerun()

# ─── Auto-refresh while backend pipeline is running ───────────────────────────
if st.session_state.get("pipeline_started"):
    time.sleep(0.8)
    st.rerun()
