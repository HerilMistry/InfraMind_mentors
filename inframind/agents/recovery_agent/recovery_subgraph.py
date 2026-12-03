import json
import os
import urllib.parse
import urllib.request

from langgraph.graph import StateGraph, END
from agents.orchestrator.cognitive_state import CognitiveState

NON_CLUSTER_ACTIONS = {"REVIEW", "INVESTIGATE", "ALERT_RULE"}


def _extract_plan(plan):
    """Normalize ExecutionPlan or dict into a plain dictionary."""
    if plan is None:
        return None
    if isinstance(plan, dict):
        return {
            "strategy_id": plan.get("strategy_id"),
            "actions": [
                a if isinstance(a, dict) else a.model_dump()
                for a in (plan.get("actions") or [])
            ],
            "safety_score": plan.get("safety_score"),
            "cost_estimate": plan.get("cost_estimate"),
        }
    return {
        "strategy_id": getattr(plan, "strategy_id", None),
        "actions": [
            a if isinstance(a, dict) else a.model_dump()
            for a in (getattr(plan, "actions", None) or [])
        ],
        "safety_score": getattr(plan, "safety_score", None),
        "cost_estimate": getattr(plan, "cost_estimate", None),
    }


def _recovery_state(raw):
    rec = dict((raw or {}).get("recovery", {}))
    rec["trail"] = list(rec.get("trail", []))
    return rec


def _query_prom_metric(prom_url: str, query: str):
    if not prom_url:
        return None
    params = urllib.parse.urlencode({"query": query})
    try:
        with urllib.request.urlopen(f"{prom_url.rstrip('/')}/api/v1/query?{params}", timeout=4) as r:
            data = json.load(r)
        res = data.get("data", {}).get("result", [])
        return float(res[0]["value"][1]) if res else None
    except Exception:
        return None


def policy_validation_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    plan = _extract_plan(state.get("selected_plan"))
    valid = bool(plan and plan.get("strategy_id") and plan.get("actions"))
    msg = (
        f"[policy_validation] validated strategy={plan['strategy_id']} "
        f"({len(plan['actions'])} actions)"
        if valid
        else "[policy_validation] rejected: missing or empty selected_plan"
    )
    print(f"[Recovery] Policy Validation Agent: {msg}")
    rec["trail"].append(msg)
    rec["plan"] = plan
    return {"validation_status": valid, "raw_signals": {**raw, "recovery": rec}}


def recovery_planner_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    plan = rec.get("plan") or _extract_plan(state.get("selected_plan"))
    planned_actions = []
    if plan:
        for idx, action in enumerate(plan.get("actions", []), start=1):
            atype = action.get("action_type", "UNKNOWN")
            target = action.get("target", "unknown")
            params = dict(action.get("parameters") or {})
            is_non_cluster = atype in NON_CLUSTER_ACTIONS
            planned_actions.append({
                "step": idx,
                "action_type": atype,
                "target": target,
                "parameters": params,
                "execution_kind": "ticket_or_noop" if is_non_cluster else "cluster_mutation",
                "simulated_intent": (
                    f"CREATE_TICKET / NOOP for {atype} on target={target}"
                    if is_non_cluster
                    else f"SIMULATED {atype} on target={target} params={params}"
                ),
            })
    msg = f"[recovery_planner] translated {len(planned_actions)} action(s) into recovery plan"
    print(f"[Recovery] Recovery Planner: {msg}")
    rec["planned_actions"] = planned_actions
    rec["trail"].append(msg)
    return {"raw_signals": {**raw, "recovery": rec}}


def failure_simulator_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    valid = bool(state.get("validation_status", False))
    planned = rec.get("planned_actions", [])
    dry_run = valid and len(planned) > 0
    msg = (
        f"[failure_simulator] [SIMULATED] dry-run passed for {len(planned)} action(s)"
        if dry_run
        else "[failure_simulator] [SIMULATED] dry-run failed (validation_status=False or empty plan)"
    )
    print(f"[Recovery] Failure Simulator: {msg}")
    rec["dry_run_simulated"] = True
    rec["trail"].append(msg)
    return {"dry_run_success": dry_run, "raw_signals": {**raw, "recovery": rec}}


def kubernetes_executor_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    dry_run = state.get("dry_run_success", False)
    if not dry_run:
        msg = "[kubernetes_executor] [SIMULATED] skipped execution due to failed dry-run"
        print(f"[Recovery] {msg}")
        rec["executed_actions"] = []
        rec["trail"].append(msg)
        return {"execution_success": False, "raw_signals": {**raw, "recovery": rec}}

    executed = []
    cluster_count = 0
    ticket_count = 0
    for item in rec.get("planned_actions", []):
        if item["action_type"] in NON_CLUSTER_ACTIONS:
            ticket_count += 1
            executed.append({
                "step": item["step"],
                "action_type": item["action_type"],
                "target": item["target"],
                "parameters": item["parameters"],
                "mode": "ticket_or_noop",
                "status": "ticket_created",
                "note": "Non-cluster follow-up action mapped to ticket / no-op.",
            })
        else:
            cluster_count += 1
            executed.append({
                "step": item["step"],
                "action_type": item["action_type"],
                "target": item["target"],
                "parameters": item["parameters"],
                "mode": "simulated",
                "status": "simulated_success",
            })

    msg = (
        f"[kubernetes_executor] [SIMULATED] simulated {cluster_count} cluster action(s), "
        f"mapped {ticket_count} follow-up action(s) to ticket/no-op (no live Kubernetes cluster modified)"
    )
    print(f"[Recovery] {msg}")
    rec["executed_actions"] = executed
    rec["trail"].append(msg)
    return {"execution_success": True, "raw_signals": {**raw, "recovery": rec}}


def recovery_verifier_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    exec_success = bool(state.get("execution_success", False))
    opt_report = raw.get("opt_report") or {}
    criteria = opt_report.get("success_criteria", "service metrics stabilize")

    mode = os.getenv("PIPELINE_MODE", "fixture").lower()
    prom_url = os.getenv("PROMETHEUS_URL", "").strip()
    verified = exec_success

    if exec_success and mode == "live" and prom_url:
        mem_val = _query_prom_metric(
            prom_url,
            "1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)",
        )
        if mem_val is not None:
            verified = mem_val < 0.85
            msg = (
                f"[recovery_verifier] checked live Prometheus memory_pressure={mem_val:.3f} "
                f"against criteria ({criteria}) -> verified={verified}"
            )
        else:
            verified = False
            msg = f"[recovery_verifier] live Prometheus metric unavailable while verifying ({criteria})"
    else:
        msg = (
            f"[recovery_verifier] [SIMULATED] post-execution check passed ({criteria})"
            if verified
            else "[recovery_verifier] [SIMULATED] verification failed (execution did not succeed)"
        )

    print(f"[Recovery] {msg}")
    rec["success_criteria"] = criteria
    rec["trail"].append(msg)
    return {"verification_success": verified, "raw_signals": {**raw, "recovery": rec}}


def rollback_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    msg = "[rollback] [SIMULATED] simulated rollback completed"
    print(f"[Recovery] Rollback Agent: {msg}")
    rec["rollback_simulated"] = True
    rec["trail"].append(msg)
    return {"raw_signals": {**raw, "recovery": rec}}


def recovery_consensus_node(state: CognitiveState):
    raw = dict(state.get("raw_signals", {}) or {})
    rec = _recovery_state(raw)
    verified = bool(state.get("verification_success", False))
    exec_success = bool(state.get("execution_success", False))

    status = "SUCCESS_SIMULATED" if verified else "FAILED_ROLLBACK_REQUIRED"
    consensus_state = "resolved" if verified else "failed_rollback_required"
    print(f"[Recovery] Consensus Reached - Incident Resolution Status: {status}")

    escalate = False
    reason = None
    if not verified:
        escalate = True
        reason = (
            "Verification failed post-execution, manual rollback oversight required."
            if exec_success
            else "Recovery validation or simulated execution failed."
        )

    plan = rec.get("plan") or _extract_plan(state.get("selected_plan"))
    rec["trail"].append(f"[consensus] status={status} consensus_state={consensus_state}")
    report = {
        "status": status,
        "simulated": True,
        "note": "Recovery execution is simulated for integration demo; no live cluster resources were modified.",
        "strategy_id": plan.get("strategy_id") if plan else None,
        "planned_actions": rec.get("planned_actions", []),
        "executed_actions": rec.get("executed_actions", []),
        "verification_success": verified,
        "trail": rec["trail"],
    }

    return {
        "escalation_flag": escalate,
        "escalation_reason": reason,
        "consensus_state": consensus_state,
        "raw_signals": {**raw, "recovery": rec, "recovery_report": report},
    }


def route_after_verification(state: CognitiveState):
    if state.get("verification_success"):
        return "consensus"
    return "rollback"


def create_recovery_subgraph():
    workflow = StateGraph(CognitiveState)

    workflow.add_node("policy_validation", policy_validation_node)
    workflow.add_node("recovery_planner", recovery_planner_node)
    workflow.add_node("failure_simulator", failure_simulator_node)
    workflow.add_node("kubernetes_executor", kubernetes_executor_node)
    workflow.add_node("recovery_verifier", recovery_verifier_node)
    workflow.add_node("rollback", rollback_node)
    workflow.add_node("consensus", recovery_consensus_node)

    workflow.set_entry_point("policy_validation")

    workflow.add_edge("policy_validation", "recovery_planner")
    workflow.add_edge("recovery_planner", "failure_simulator")
    workflow.add_edge("failure_simulator", "kubernetes_executor")
    workflow.add_edge("kubernetes_executor", "recovery_verifier")

    workflow.add_conditional_edges("recovery_verifier", route_after_verification, {
        "consensus": "consensus",
        "rollback": "rollback",
    })

    workflow.add_edge("rollback", "consensus")
    workflow.add_edge("consensus", END)

    return workflow.compile()
