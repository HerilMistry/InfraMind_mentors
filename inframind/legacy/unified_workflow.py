from agents.orchestrator.cognitive_state import CognitiveState
from agents.root_cause_agent.rca_subgraph import create_rca_subgraph
from agents.optimization_agent.optimization_subgraph import create_optimization_subgraph
from agents.recovery_agent.recovery_subgraph import create_recovery_subgraph

def create_unified_workflow():
    """
    Unified workflow that connects RCA, Optimization, and Recovery subgraphs.
    Handles all cases like gray failures and ensures consistent metrics and parameters.
    """
    # Create individual subgraphs
    rca_workflow = create_rca_subgraph()
    optimization_workflow = create_optimization_subgraph()
    recovery_workflow = create_recovery_subgraph()

    # Unified workflow
    def unified_workflow(state: CognitiveState):
        print("[Unified Workflow] Starting RCA...")
        rca_output = rca_workflow.invoke(state)

        if rca_output.get("escalation_flag"):
            print("[Unified Workflow] RCA escalation required. Exiting workflow.")
            return rca_output

        print("[Unified Workflow] Starting Optimization...")
        optimization_output = optimization_workflow.invoke(rca_output)

        if optimization_output.get("escalation_flag"):
            print("[Unified Workflow] Optimization escalation required. Exiting workflow.")
            return optimization_output

        print("[Unified Workflow] Starting Recovery...")
        recovery_output = recovery_workflow.invoke(optimization_output)

        print("[Unified Workflow] Workflow completed.")
        return recovery_output

    return unified_workflow

if __name__ == "__main__":
    # Example usage
    unified_workflow = create_unified_workflow()

    # Example incident state
    example_state = CognitiveState({
        "raw_signals": {},
        "incident_declared": True,
        "active_patterns": ["Gray Failure"],
        "risk_score": 0.9,
        "ttf_estimate": 15.0
    })

    result = unified_workflow(example_state)
    print("\nFinal Output:", result)