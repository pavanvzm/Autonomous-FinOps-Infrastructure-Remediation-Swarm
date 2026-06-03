"""
LangGraph Graph Builder for the FinOps Swarm.

Builds a cyclic StateGraph that:
  1. Runs telemetry → finops → iac_gen → simulate
  2. If simulation FAILS, route BACK to iac_gen (retry_count ≤ 3)
  3. If simulation PASSES, route to HITL approval
  4. On approval → apply → END
  5. On reject/expire → END

Each node is a stub that can be called directly (for testing) or
wrapped inside a Temporal activity for production orchestration.

References:
  - ARCHITECTURE.md §2 "Graph Builder with Conditional Routing Logic"
  - langgraph StateGraph
"""

import logging

from langgraph.graph import StateGraph, END
from langgraph.checkpoint.memory import MemorySaver

from finops_swarm.graph.state import FinOpsSwarmState

logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════
#  Graph Builder
# ═══════════════════════════════════════════════════════════════


def build_remediation_graph() -> StateGraph:
    """
    Build a cyclic LangGraph for the remediation pipeline.

    The graph has these nodes and edges:

      analyze_telemetry
            │
            ▼
      run_finops_strategy
            │
            ▼
      generate_iac ◄──────────────────────┐
            │                              │
            ▼                              │
      run_simulation ──(fail, retry<3) ────┤
            │                              │
            │  (fail, retry≥3)             │
            │  ───────────────► handle_failure
            │
            ▼
      request_approval ──(rejected/expired)──► END
            │
            │  (approved)
            ▼
      execute_remediation ──► END
    """
    graph = StateGraph(FinOpsSwarmState)

    # ── Register nodes ──────────────────────────────────
    graph.add_node("analyze_telemetry", node_analyze_telemetry)
    graph.add_node("run_finops_strategy", node_run_finops_strategy)
    graph.add_node("generate_iac", node_generate_iac)
    graph.add_node("run_simulation", node_run_simulation)
    graph.add_node("request_approval", node_request_approval)
    graph.add_node("execute_remediation", node_execute_remediation)
    graph.add_node("handle_failure", node_handle_failure)

    # ── Edges ───────────────────────────────────────────
    graph.set_entry_point("analyze_telemetry")

    # Linear flow until simulation
    graph.add_edge("analyze_telemetry", "run_finops_strategy")
    graph.add_edge("run_finops_strategy", "generate_iac")
    graph.add_edge("generate_iac", "run_simulation")

    # ── Simulation result: pass → approval, fail → retry ──
    graph.add_conditional_edges(
        "run_simulation",
        router_after_simulation,
        {
            "request_approval": "request_approval",
            "retry_iac": "generate_iac",  # cycle back
            "handle_failure": "handle_failure",  # max retries exhausted
        },
    )

    # Approval routing
    graph.add_conditional_edges(
        "request_approval",
        router_after_approval,
        {
            "execute_remediation": "execute_remediation",
            END: END,
        },
    )

    # Remediation → END
    graph.add_edge("execute_remediation", END)
    graph.add_edge("handle_failure", END)

    return graph


def compile_remediation_graph():
    """
    Build and compile the remediation graph with an in-memory checkpointer.

    Returns a compiled LangGraph that can be invoked with `.ainvoke()` or
    `.astream()` for production use.

    The MemorySaver checkpointer enables:
      - Thread-level persistence (resumable conversations)
      - State inspection between nodes
      - NodeInterrupt support
    """
    graph = build_remediation_graph()
    checkpointer = MemorySaver()
    return graph.compile(checkpointer=checkpointer)


# ═══════════════════════════════════════════════════════════════
#  Routing Functions
# ═══════════════════════════════════════════════════════════════


def router_after_simulation(state: FinOpsSwarmState) -> str:
    """
    Conditional routing based on simulation results.

    - PASSED → request_approval
    - FAILED with retries remaining → retry_iac
    - FAILED with no retries → handle_failure

    Reads:
      state['simulation']['passed'] (bool)
      state['retry_count'] (int)

    Returns the name of the next node.
    """
    sim = state.get("simulation")

    if sim is None:
        logger.warning("No simulation result found — routing to handle_failure")
        return "handle_failure"

    if sim.get("passed", False):
        logger.info("Simulation PASSED — routing to request_approval")
        return "request_approval"

    retry_count = state.get("retry_count", 0)
    if retry_count < 3:
        logger.info(
            f"Simulation FAILED (retry {retry_count}/3) — routing back to generate_iac"
        )
        return "retry_iac"

    logger.error(
        f"Simulation FAILED after {retry_count} retries — routing to handle_failure"
    )
    return "handle_failure"


def router_after_approval(state: FinOpsSwarmState) -> str:
    """
    Route to execution or terminate based on human decision.

    - "approved" → execute_remediation
    - "rejected", "expired", or None → END

    Reads:
      state['approval']['status'] (str | None)
    """
    approval = state.get("approval")

    if approval is None:
        logger.warning("No approval state — routing to END")
        return END

    status = approval.get("status")
    if status == "approved":
        logger.info("Approval GRANTED — routing to execute_remediation")
        return "execute_remediation"

    logger.info(
        f"Approval status: {status} — routing to END"
    )
    return END


# ═══════════════════════════════════════════════════════════════
#  Node Functions
# ═══════════════════════════════════════════════════════════════


def node_analyze_telemetry(state: FinOpsSwarmState) -> dict:
    """
    Analyze raw telemetry data.

    In production, this node is a pass-through because the real work
    happens in the Temporal activity. Here it simply records the phase
    and extracts telemetry identifiers.

    Returns a partial state update dict.
    """
    telemetry = state.get("telemetry", {})
    logger.info(
        f"Analyzing telemetry for {telemetry.get('resource_id', 'unknown')} "
        f"({telemetry.get('resource_type', 'unknown')})"
    )
    return {"phase": "telemetry_analyzed"}


def node_run_finops_strategy(state: FinOpsSwarmState) -> dict:
    """
    Run FinOps cost/risk analysis.

    Records the result in state['finops'] and advances the phase.

    Returns a partial state update dict.
    """
    finops = state.get("finops")
    if finops:
        logger.info(
            f"FinOps analysis: save ${finops.get('monthly_savings', 0):.0f}/mo "
            f"risk={finops.get('risk_score', 0.5):.2f}"
        )
    return {"phase": "finops_analyzed"}


def node_generate_iac(state: FinOpsSwarmState) -> dict:
    """
    Generate (or regenerate) an IaC proposal.

    CRITICAL: This node INCREMENTS retry_count so the conditional
    edge in router_after_simulation can detect when max retries
    have been exhausted.

    In the retry loop, generates a new proposal (or alternative) and
    appends it to state['proposals'] via the operator.add reducer.

    Returns a partial state update dict.
    """
    current_retry = state.get("retry_count", 0) + 1
    logger.info(
        f"Generating IaC proposal (attempt {current_retry}) "
        f"for {state.get('resource_id', 'unknown')}"
    )
    return {
        "retry_count": current_retry,
        "phase": f"iac_generated_attempt_{current_retry}",
    }


def node_run_simulation(state: FinOpsSwarmState) -> dict:
    """
    Run digital twin simulation for the current IaC proposal.

    Sets state['simulation'] to the result. The conditional edge
    router_after_simulation will check simulation['passed'] to
    decide the next step.

    Returns a partial state update dict.
    """
    logger.info(
        f"Running simulation for {state.get('resource_id', 'unknown')} "
        f"(attempt {state.get('retry_count', 0)})"
    )
    return {"phase": "simulation_completed"}


def node_request_approval(state: FinOpsSwarmState) -> dict:
    """
    Send Slack Block Kit approval request and wait for human response.

    In the Temporal workflow, this is handled by signals and
    workflow.wait_condition. In the LangGraph graph, it sets the
    approval state and advances the phase.

    Returns a partial state update dict.
    """
    logger.info(
        f"Requesting human approval for {state.get('resource_id', 'unknown')}"
    )
    return {"phase": "approval_requested"}


def node_execute_remediation(state: FinOpsSwarmState) -> dict:
    """
    Apply Terraform changes in the real workspace.

    Sets state['remediation'] to the execution result.

    Returns a partial state update dict.
    """
    logger.info(
        f"Executing remediation for {state.get('resource_id', 'unknown')}"
    )
    return {"phase": "remediation_executed"}


def node_handle_failure(state: FinOpsSwarmState) -> dict:
    """
    Alert on-call and dead-letter the event.

    This is the terminal failure node. It logs the error and
    records it in the state.

    Returns a partial state update dict.
    """
    error_msg = state.get("error", "Unknown failure")
    errors = state.get("errors", [])
    logger.error(
        f"Remediation FAILED for {state.get('resource_id', 'unknown')}: "
        f"{error_msg} ({len(errors)} errors accumulated)"
    )
    return {
        "phase": "failed",
        "error": error_msg,
    }
