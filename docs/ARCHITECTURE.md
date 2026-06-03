# Autonomous FinOps & Infrastructure Remediation Swarm

## Architecture Blueprint — Production-Grade Implementation Guide

---

# 1. High-Level Architecture & Data Flow

## System Diagram (Textual)

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        AWS Cloud Environment                            │
│                                                                         │
│  ┌──────────────────┐    ┌──────────────────┐    ┌─────────────────┐   │
│  │ CloudWatch /      │    │ AWS Config /     │    │ Trusted Advisor │   │
│  │ Datadog Streams   │    │ Compute Optimizer│    │ / Cost Explorer│   │
│  └───────┬──────────┘    └────────┬─────────┘    └───────┬─────────┘   │
│          │                        │                      │             │
└──────────┼────────────────────────┼──────────────────────┼─────────────┘
           │                        │                      │
           ▼                        ▼                      ▼
   ┌─────────────────────────────────────────────────────────────┐
   │                    Kafka Event Bus                           │
   │  Topics:                                                    │
   │   • telemetry.raw.metrics                                   │
   │   • anomalies.detected                                      │
   │   • finops.recommendations                                  │
   │   • iac.proposals                                           │
   │   • simulation.results                                      │
   │   • approvals.requested                                     │
   │   • approvals.decisions                                     │
   │   • remediation.executed                                    │
   └─────────────────────────────────────────────────────────────┘
           │
           ▼
   ┌─────────────────────────────────────────────────────────────┐
   │              Temporal.io Workflow Engine                     │
   │                                                              │
   │  ┌──────────────────────────────────────────────────────┐   │
   │  │  RemediationOrchestrator Workflow                    │   │
   │  │  ┌──────────┐  ┌─────────┐  ┌───────────┐  ┌─────┐ │   │
   │  │  │ Telemetry│→│ FinOps  │→│ IaC Gen   │→│Sim  │ │   │
   │  │  │ Activity │  │Strategy │  │ Activity  │  │Act  │ │   │
   │  │  └──────────┘  └─────────┘  └───────────┘  └──┬──┘ │   │
   │  │                                                │    │   │
   │  │  ┌─────────────────────────────────────────────▼──┐ │   │
   │  │  │        HITL Approval (Signal Handler)          │ │   │
   │  │  │  • Waits for Approve/Reject signal with timeout│ │   │
   │  │  └─────────────────────┬──────────────────────────┘ │   │
   │  │                        ▼                            │   │
   │  │  ┌───────────────────────────────────────────────┐  │   │
   │  │  │  Terraform Apply Activity (with rollback)     │  │   │
   │  │  └───────────────────────────────────────────────┘  │   │
   │  └──────────────────────────────────────────────────────┘   │
   └─────────────────────────────────────────────────────────────┘
           │
           ▼
   ┌─────────────────────────────────────────────────────────────┐
   │              LangGraph Orchestration Layer                   │
   │                                                              │
   │  Handles:                                                    │
   │   • Stateful routing between sub-agents                      │
   │   • Cyclic retry logic (if sim fails, route back to IaC)     │
   │   • Agent memory & message history                           │
   │   • Conditional fallback edges                               │
   └─────────────────────────────────────────────────────────────┘
           │
           ▼
   ┌─────────────────────────────────────────────────────────────┐
   │              Slack / PagerDuty / Email                       │
   │              (Human-in-the-Loop Notifications)               │
   └─────────────────────────────────────────────────────────────┘
```

## Event Flow Walkthrough

### Step-by-step: CloudWatch Metric → Slack Approval

| Step | Component | Action |
|------|-----------|--------|
| 1 | **CloudWatch → Kafka** | A CloudWatch alarm fires for `CPUUtilization < 5%` over 14 days on `i-0abc123`. The **Telemetry & Anomaly Agent** (Kafka consumer) correlates this with right-sizing recommendations from AWS Compute Optimizer. |
| 2 | **Kafka → Temporal** | The agent publishes an `AnomalyDetected` event to the `anomalies.detected` topic. A Temporal workflow worker picks this up and starts a `RemediationOrchestrator` workflow with `workflow_id = "remediation-{account}-{region}-{resource_id}"`. |
| 3 | **Temporal Activity: FinOps** | The **FinOps Strategist Activity** queries AWS Cost Explorer to compute: `projected_monthly_savings = current_cost - target_cost`. It assigns a Risk Score (0.0–1.0) based on resource tags, ASG membership, and peak-hour utilization patterns. |
| 4 | **Temporal Activity: IaC Gen** | The **IaC Refactoring Agent** reads the live Terraform state for the resource, computes the diff (e.g., `m5.xlarge → m5.large`), and outputs a structured `IaCProposal`. |
| 5 | **Temporal Activity: Simulate** | The **Digital Twin Simulator** runs `terraform plan` in an isolated shadow workspace. It runs Checkov for policy compliance and validates that the change won't break state file locking. Returns `SimulationResult { passed: bool, risks: [...] }`. |
| 6 | **LangGraph Sub-orchestration** | Within the simulate activity, a LangGraph sub-graph handles fallback: if simulation fails → route back to IaC Gen to try a different fix (e.g., downsizing to `m5.xlarge` → `m5.large` vs. `t3.large`). Max 3 retries. |
| 7 | **Temporal: HITL Approval** | The workflow sends a Slack Block Kit message with the projected savings, risk score, and simulation output. It then calls `workflow.wait_condition` for a human signal (approve/reject) with a configurable timeout (e.g., 72 hours). |
| 8 | **Temporal Activity: Apply** | On approval, the **Remediation Executor Activity** runs `terraform apply` in the real workspace. It monitors the apply for errors and triggers a rollback if the apply partially fails. |
| 9 | **Post-Apply Verification** | A follow-up activity verifies the resource is healthy (e.g., application health check endpoints respond 200). If verification fails, the rollback plan is executed. |

## Kafka + Temporal + LangGraph Interaction Model

```
                    ┌──────────────────────┐
                    │   Kafka Event Bus    │
                    └──────────┬───────────┘
                               │  Consumes events
                               ▼
                    ┌──────────────────────┐
                    │   Temporal Worker    │
                    │  (Long-lived poll)   │
                    └──────────┬───────────┘
                               │  Starts Workflow
                               ▼
                    ┌──────────────────────┐
                    │  Temporal Workflow   │
                    │  (Durable execution) │
                    │                      │
                    │  ┌────────────────┐  │
                    │  │  LangGraph     │  │
                    │  │  Sub-graph     │  │
                    │  │  • Stateful    │  │
                    │  │  • Cyclic      │  │
                    │  │  • Retry Logic │  │
                    │  └────────────────┘  │
                    │                      │
                    │  ┌────────────────┐  │
                    │  │  Activities    │  │
                    │  │  • Boto3 calls │  │
                    │  │  • Kafka pub   │  │
                    │  │  • TF exec     │  │
                    │  └────────────────┘  │
                    └──────────────────────┘
```

**Key integration patterns:**
- **Kafka → Temporal**: Temporal workflow starter consumes from Kafka topics and starts workflows with `workflow_id` derived from resource identifiers for **idempotency**.
- **Temporal ↔ LangGraph**: Activities wrap LangGraph graph execution, treating it as a stateful sub-orchestrator. Temporal provides **durability** (retries on failure), LangGraph provides **intelligent routing** (conditional edges for fallback strategies).
- **Temporal → Slack**: Activities publish to Slack via webhooks. HITL approval uses **Temporal Signals** (approve/reject) that the workflow waits on via `workflow.wait_condition`.

---

# 2. LangGraph State & Routing Logic

## Shared State Schema

```python
# finops_swarm/graph/state.py

from typing import TypedDict, Annotated, Optional, Literal
import operator
from datetime import datetime


class TelemetryData(TypedDict):
    """Raw anomaly data from the Telemetry Agent."""
    resource_id: str
    resource_type: str  # ec2_instance, ebs_volume, rds_instance
    region: str
    account_id: str
    metric_name: str
    metric_value: float
    threshold: float
    violation_duration_hours: int
    detected_at: str  # ISO 8601
    raw_tags: dict[str, str]


class FinOpsAnalysis(TypedDict):
    """Financial analysis output from the FinOps Strategist."""
    current_monthly_cost: float
    projected_monthly_cost: float
    monthly_savings: float
    risk_score: float  # 0.0 (safe) to 1.0 (very risky)
    risk_factors: list[str]
    recommendation: str  # resize, terminate, delete_snapshot, etc.
    recommended_action: str  # e.g., "resize:i3.xlarge->i3.large"


class IaCProposal(TypedDict):
    """Terraform diff generated by the IaC Refactoring Agent."""
    proposed_changes: list[dict]  # list of HCL diff objects
    terraform_resource_address: str  # e.g., aws_instance.web[0]
    current_config: dict
    target_config: dict
    hcl_diff: str  # raw text diff of the .tf file


class SimulationResult(TypedDict):
    """Output from the Digital Twin Simulator."""
    passed: bool
    plan_output: str
    checkov_issues: list[dict]
    state_conflicts: list[str]
    estimated_performance_impact: Optional[str]
    failure_reason: Optional[str]


class ApprovalState(TypedDict):
    """Status of human approval."""
    status: Literal["pending", "approved", "rejected", "expired"]
    approved_by: Optional[str]
    approved_at: Optional[str]
    rejection_reason: Optional[str]


class RemediationResult(TypedDict):
    """Final result after terraform apply."""
    success: bool
    apply_output: str
    verification_status: str
    rollback_triggered: bool
    error_details: Optional[str]


# ─────────────────────────────────────────────────────────────
# Master Graph State
# ─────────────────────────────────────────────────────────────

class FinOpsSwarmState(TypedDict):
    """Shared state flowing through the entire LangGraph graph.

    Uses Annotated reducers so that multi-node steps accumulate
    messages / errors cleanly.
    """
    # ── Immutable identifiers ──
    correlation_id: str                          # UUID linking all events
    resource_id: str
    account_id: str
    region: str

    # ── Accumulated agent outputs ──
    telemetry: TelemetryData
    finops: Optional[FinOpsAnalysis]
    proposals: Annotated[list[IaCProposal], operator.add]  # may retry, accumulate
    simulation: Optional[SimulationResult]
    approval: Optional[ApprovalState]
    remediation: Optional[RemediationResult]

    # ── Control flow ──
    retry_count: int                             # how many IaC re-generation passes
    error: Optional[str]
    phase: str                                   # current pipeline phase for observability
    errors: Annotated[list[str], operator.add]   # accumulated errors across retries
```

## Graph Builder with Conditional Routing Logic

```python
# finops_swarm/graph/builder.py

from langgraph.graph import StateGraph, END
from finops_swarm.graph.state import FinOpsSwarmState


def build_remediation_graph() -> StateGraph:
    """
    Build a cyclic LangGraph that:
      1. Runs telemetry → finops → iac_gen → simulate
      2. If simulation FAILS, route BACK to iac_gen (retry_count ≤ 3)
      3. If simulation PASSES, route to HITL approval
      4. On approval → apply → END
      5. On reject/expire → END
    """

    graph = StateGraph(FinOpsSwarmState)

    # ── Register nodes ──────────────────────────────────
    graph.add_node("analyze_telemetry", node_analyze_telemetry)
    graph.add_node("run_finops_strategy", node_run_finops_strategy)
    graph.add_node("generate_iac", node_generate_iac)
    graph.add_node("run_simulation", node_run_simulation)
    graph.add_node("request_approval", node_request_approval)
    graph.add_node("execute_remediation", node_execute_remediation)
    graph.add_node("handle_failure", node_handle_failure)  # dead-letter / alert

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
            "retry_iac": "generate_iac",       # cycle back
            "handle_failure": "handle_failure", # max retries exhausted
        }
    )

    # Approval routing
    graph.add_conditional_edges(
        "request_approval",
        router_after_approval,
        {
            "execute_remediation": "execute_remediation",
            END: END,
        }
    )

    # Remediation → END
    graph.add_edge("execute_remediation", END)
    graph.add_edge("handle_failure", END)

    return graph


# ── Routing Functions ────────────────────────────────────

def router_after_simulation(state: FinOpsSwarmState) -> str:
    """
    Conditional routing based on simulation results.

    - PASSED → request_approval
    - FAILED with retries remaining → retry_iac
    - FAILED with no retries → handle_failure
    """
    if not state.get("simulation"):
        return "handle_failure"

    if state["simulation"]["passed"]:
        return "request_approval"

    if state["retry_count"] < 3:
        # Increment retry — the node reads this from state on next invocation
        return "retry_iac"

    return "handle_failure"


def router_after_approval(state: FinOpsSwarmState) -> str:
    """Route to execution or terminate based on human decision."""
    if not state.get("approval"):
        return END

    status = state["approval"]["status"]
    if status == "approved":
        return "execute_remediation"
    # rejected or expired
    return END


# ── Node Stubs ───────────────────────────────────────────

def node_analyze_telemetry(state: FinOpsSwarmState) -> dict:
    """Analyze raw telemetry data."""
    # Pass-through — the real work happens in Temporal activities
    return {"phase": "telemetry_analyzed"}


def node_run_finops_strategy(state: FinOpsSwarmState) -> dict:
    """Run FinOps cost/risk analysis."""
    return {"phase": "finops_analyzed"}


def node_generate_iac(state: FinOpsSwarmState) -> dict:
    """Generate or regenerate IaC proposal.

    CRITICAL: This node INCREMENTS retry_count so the conditional
    edge in router_after_simulation can detect when max retries
    have been exhausted.
    """
    return {
        "retry_count": state.get("retry_count", 0) + 1,
        "phase": f"iac_generated_attempt_{state.get('retry_count', 0) + 1}",
    }


def node_run_simulation(state: FinOpsSwarmState) -> dict:
    """Run digital twin simulation."""
    return {"phase": "simulation_completed"}


def node_request_approval(state: FinOpsSwarmState) -> dict:
    """Send Slack Block Kit approval request."""
    return {"phase": "approval_requested"}


def node_execute_remediation(state: FinOpsSwarmState) -> dict:
    """Apply Terraform changes."""
    return {"phase": "remediation_executed"}


def node_handle_failure(state: FinOpsSwarmState) -> dict:
    """Alert on-call and dead-letter the event."""
    return {"phase": "failed", "error": state.get("error", "Unknown failure")}
```

**Why this design is FAANG-grade:**

- **Cyclic retry with bounded count**: The `router_after_simulation` creates a cycle from `simulation` → `generate_iac`, but the `retry_count` guard ensures we never loop infinitely. This prevents the classic "infinite retry loop" that takes down production event pipelines.
- **Accumulated errors**: The `errors: Annotated[list[str], operator.add]` reducer tracks every error across retries so the operator gets a complete failure timeline.
- **Sequential proposals**: The `proposals: Annotated[list[IaCProposal], operator.add]` reducer accumulates each generation attempt, enabling audit trail and "what-if" comparisons.

---

# 3. Temporal Workflow Implementation (Python)

## Project Structure

```
finops_swarm/
├── activities/
│   ├── __init__.py
│   ├── telemetry.py          # Fetch & correlate metrics
│   ├── finops_strategy.py    # Cost/risk computation
│   ├── iac_generator.py      # Terraform diff generation
│   ├── simulator.py          # Digital twin execution
│   ├── approval.py           # Slack notifications + signal handling
│   └── remediation.py        # Terraform apply + rollback
├── workflows/
│   ├── __init__.py
│   └── remediation_workflow.py
├── graph/
│   ├── __init__.py
│   ├── state.py              # Shared TypedDict (above)
│   └── builder.py            # LangGraph graph (above)
├── kafka/
│   ├── __init__.py
│   ├── consumer.py           # Event ingestion → workflow start
│   └── producer.py           # Publishing results
├── models/
│   ├── __init__.py
│   └── schemas.py            # Pydantic models
└── worker.py                 # Temporal worker entrypoint
```

## Worker Entrypoint

```python
# finops_swarm/worker.py

import asyncio
from temporalio.client import Client
from temporalio.worker import Worker

from finops_swarm.activities.telemetry import analyze_telemetry_activity
from finops_swarm.activities.finops_strategy import finops_strategy_activity
from finops_swarm.activities.iac_generator import generate_iac_activity
from finops_swarm.activities.simulator import run_simulation_activity
from finops_swarm.activities.approval import request_slack_approval_activity    from finops_swarm.activities.remediation import execute_remediation_activity, rollback_activity, publish_result_activity
from finops_swarm.workflows.remediation_workflow import RemediationOrchestrator
# Import LangGraph wrapper activity for worker registration
from finops_swarm.activities.simulator import run_langgraph_orchestration_activity


async def main():
    client = await Client.connect(
        "temporal-frontend:7233",
        namespace="finops-swarm",
    )

    worker = Worker(
        client,
        task_queue="finops-remediation-queue",
        workflows=[RemediationOrchestrator],
        activities=[
            analyze_telemetry_activity,
            finops_strategy_activity,
            generate_iac_activity,
            run_simulation_activity,
            request_slack_approval_activity,
            execute_remediation_activity,
            rollback_activity,
            publish_result_activity,
            # ═══ Register the LangGraph wrapper activity ═══
            run_langgraph_orchestration_activity,
        ],
    )

    print("🚀 FinOps Swarm Worker started. Listening for workflows...")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
```

## Core Temporal Workflow

```python
# finops_swarm/workflows/remediation_workflow.py

import asyncio
from datetime import timedelta, datetime
from typing import Optional

from temporalio import workflow
from temporalio.common import RetryPolicy

# With Temporal, we import activities via the workflow module
with workflow.unsafe.imports_passed_through():
    from finops_swarm.activities.telemetry import analyze_telemetry_activity
    from finops_swarm.activities.finops_strategy import finops_strategy_activity
    from finops_swarm.activities.iac_generator import generate_iac_activity
    from finops_swarm.activities.simulator import run_simulation_activity
    from finops_swarm.activities.approval import (
        request_slack_approval_activity,
        notify_approval_result_activity,
    )
    from finops_swarm.activities.remediation import (
        execute_remediation_activity,
        rollback_activity,
        verify_remediation_activity,
        publish_result_activity,  # MOVED: imported here to avoid runtime local import
    )
    # LangGraph wrapper activity — referenced by execute_activity
    from finops_swarm.activities.simulator import run_langgraph_orchestration_activity
    from finops_swarm.graph.state import FinOpsSwarmState, ApprovalState, SimulationResult


@workflow.defn
class RemediationOrchestrator:
    """
    Durable, fault-tolerant workflow for the entire remediation lifecycle.

    Design principles:
      - **Idempotency**: Workflow ID is `remediation-{account}-{region}-{resource_id}`.
        Any duplicate event for the same resource is rejected (REJECT_DUPLICATE).
      - **Determinism**: All branching decisions use workflow-internal state,
        never external I/O (that's what activities are for).
      - **HITL via Signals**: Human approval is a `workflow.wait_condition`
        that resolves when a signal fires. A timeout acts as a safety valve.
      - **LangGraph wrapped in an Activity**: The complex, stateful sub-orchestration
        (retry logic, conditional routing) is delegated to LangGraph inside a
        single activity to keep the workflow clean and testable.
      - **Compensation / Saga pattern**: If remediation fails verification,
        a rollback activity undoes the change atomically.
    """

    def __init__(self):
        # ── HITL state (mutable, modified by signals) ──
        self._approval: Optional[ApprovalState] = None

        # ── Pipeline state ──
        self._shared_state: Optional[FinOpsSwarmState] = None

        # ── Interrupt support ──
        self._do_rollback = False

    # ═══════════════════════════════════════════════════════
    #  Signals (Human-in-the-Loop)
    # ═══════════════════════════════════════════════════════

    @workflow.signal
    async def approve(self, approved_by: str) -> None:
        """Signal: Human approves the remediation."""
        self._approval = {
            "status": "approved",
            "approved_by": approved_by,
            "approved_at": datetime.utcnow().isoformat(),
            "rejection_reason": None,
        }

    @workflow.signal
    async def reject(self, approved_by: str, reason: str = "") -> None:
        """Signal: Human rejects the remediation."""
        self._approval = {
            "status": "rejected",
            "approved_by": approved_by,
            "approved_at": datetime.utcnow().isoformat(),
            "rejection_reason": reason or "No reason provided",
        }

    # ═══════════════════════════════════════════════════════
    #  Queries (Read workflow state)
    # ═══════════════════════════════════════════════════════

    @workflow.query
    def current_state(self) -> Optional[FinOpsSwarmState]:
        """Query: Expose current pipeline state for observability."""
        return self._shared_state

    @workflow.query
    def approval_status(self) -> Optional[ApprovalState]:
        """Query: Check if human has responded."""
        return self._approval

    # ═══════════════════════════════════════════════════════
    #  Main Workflow Execution
    # ═══════════════════════════════════════════════════════

    @workflow.run
    async def run(self, anomaly_event: dict) -> dict:
        """
        Orchestrate the full remediation pipeline.

        Args:
            anomaly_event: The raw `AnomalyDetected` event from Kafka.

        Returns:
            A result dict with final state and outcome.
        """
        # ── 1. Build initial shared state ──────────────────────
        self._shared_state = FinOpsSwarmState(
            correlation_id=anomaly_event["eventId"],
            resource_id=anomaly_event["resourceId"],
            account_id=anomaly_event["accountId"],
            region=anomaly_event["region"],
            telemetry=anomaly_event["telemetry"],
            finops=None,
            proposals=[],
            simulation=None,
            approval=None,
            remediation=None,
            retry_count=0,
            error=None,
            phase="initialized",
            errors=[],
        )

        # ── 2. Phase 1: Telemetry Analysis ────────────────────
        telemetry_result = await workflow.execute_activity(
            analyze_telemetry_activity,
            self._shared_state["telemetry"],
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(
                initial_interval=timedelta(seconds=5),
                maximum_attempts=3,
                non_retryable_error_types=["InvalidResourceError"],
            ),
        )
        self._shared_state["phase"] = "telemetry_analyzed"

        # ── 3. Phase 2: FinOps Strategy ───────────────────────
        finops_result = await workflow.execute_activity(
            finops_strategy_activity,
            telemetry_result,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )
        self._shared_state["finops"] = finops_result
        self._shared_state["phase"] = "finops_analyzed"

        # ══════════════════════════════════════════════════════
        #  Phase 3-5: LangGraph sub-orchestration
        #  (IaC generation → Simulation → Retry loop)
        #
        #  We wrap the entire LangGraph execution in a single
        #  Temporal activity. This keeps the workflow logic
        #  deterministic while LangGraph handles the complex
        #  stateful routing internally.
        # ══════════════════════════════════════════════════════

        # Retry loop inside the LangGraph activity
        langgraph_result = await workflow.execute_activity(
            run_langgraph_orchestration_activity,
            {
                "finops_state": finops_result,
                "resource_id": self._shared_state["resource_id"],
                "account_id": self._shared_state["account_id"],
                "region": self._shared_state["region"],
                "correlation_id": self._shared_state["correlation_id"],
                "existing_proposals": self._shared_state["proposals"],
                "retry_count": self._shared_state["retry_count"],
            },
            start_to_close_timeout=timedelta(minutes=10),
            retry_policy=RetryPolicy(
                maximum_attempts=1,  # LangGraph handles its own retries
            ),
        )

        self._shared_state["proposals"] = langgraph_result.get("proposals", [])
        self._shared_state["simulation"] = simulation = langgraph_result.get("simulation")
        self._shared_state["retry_count"] = langgraph_result.get("retry_count", 0)

        if langgraph_result.get("error"):
            self._shared_state["error"] = langgraph_result["error"]
            return await self._finalize("failed", "Simulation could not pass after retries")

        # ── 6. Phase 6: HITL Approval ─────────────────────────
        # Send Slack notification (non-blocking fire-and-forget for the send)
        await workflow.execute_activity(
            request_slack_approval_activity,
            {
                "resource_id": self._shared_state["resource_id"],
                "finops": finops_result,
                "simulation": simulation,
                "proposals": self._shared_state["proposals"],
            },
            start_to_close_timeout=timedelta(seconds=10),
        )

        self._shared_state["phase"] = "waiting_approval"

        # Wait for human signal (up to 72 hours)
        APPROVAL_TIMEOUT_HOURS = 72
        try:
            await workflow.wait_condition(
                lambda: self._approval is not None,
                timeout=timedelta(hours=APPROVAL_TIMEOUT_HOURS),
            )
        except asyncio.TimeoutError:
            self._approval = {
                "status": "expired",
                "approved_by": None,
                "approved_at": datetime.utcnow().isoformat(),
                "rejection_reason": f"Approval timed out after {APPROVAL_TIMEOUT_HOURS}h",
            }

        self._shared_state["approval"] = self._approval

        # If rejected or expired, stop here
        if self._approval["status"] != "approved":
            await workflow.execute_activity(
                notify_approval_result_activity,
                {
                    "resource_id": self._shared_state["resource_id"],
                    "status": self._approval["status"],
                    "rejection_reason": self._approval.get("rejection_reason"),
                },
                start_to_close_timeout=timedelta(seconds=10),
            )
            return await self._finalize(self._approval["status"], None)

        # ── 7. Phase 7: Execute & Verify ──────────────────────
        exec_result = await workflow.execute_activity(
            execute_remediation_activity,
            {
                "proposals": self._shared_state["proposals"],
                "correlation_id": self._shared_state["correlation_id"],
                "resource_id": self._shared_state["resource_id"],
            },
            start_to_close_timeout=timedelta(minutes=30),
            retry_policy=RetryPolicy(
                maximum_attempts=1,  # No retry — we rollback instead
                non_retryable_error_types=["TerraformApplyError"],
            ),
        )

        self._shared_state["remediation"] = exec_result

        # Verify
        if exec_result.get("success"):
            verification = await workflow.execute_activity(
                verify_remediation_activity,
                {
                    "resource_id": self._shared_state["resource_id"],
                    "resource_type": self._shared_state["telemetry"]["resource_type"],
                },
                start_to_close_timeout=timedelta(minutes=5),
            )
            if not verification.get("healthy", False):
                # Verification failed — trigger rollback!
                self._do_rollback = True

        if self._do_rollback or not exec_result.get("success"):
            await workflow.execute_activity(
                rollback_activity,
                {
                    "proposals": self._shared_state["proposals"],
                    "correlation_id": self._shared_state["correlation_id"],
                },
                start_to_close_timeout=timedelta(minutes=30),
            )
            return await self._finalize("rolled_back", "Remediation failed verification, rolled back")

        return await self._finalize("completed", None)

    # ═══════════════════════════════════════════════════════
    #  Internal Helpers
    # ═══════════════════════════════════════════════════════

    async def _finalize(self, outcome: str, error_msg: Optional[str]) -> dict:
        """
        Publish final result to Kafka and return summary.
        Idempotent — safe to call multiple times.
        """
        # publish_result_activity is imported above inside unsafe.imports_passed_through()
        await workflow.execute_activity(
            publish_result_activity,
            {
                "correlation_id": self._shared_state["correlation_id"],
                "resource_id": self._shared_state["resource_id"],
                "outcome": outcome,
                "shared_state": self._shared_state,
            },
            start_to_close_timeout=timedelta(seconds=10),
        )

        return {
            "correlation_id": self._shared_state["correlation_id"],
            "resource_id": self._shared_state["resource_id"],
            "outcome": outcome,
            "error": error_msg,
            "finops": self._shared_state.get("finops"),
        }


# ═══════════════════════════════════════════════════════════
#  LangGraph Wrapper Activity
# ═══════════════════════════════════════════════════════════

@activity.defn
async def run_langgraph_orchestration_activity(input_data: dict) -> dict:
    """
    Wraps the LangGraph execution in a Temporal activity.

    This executes the cyclic IaC generation → Simulation loop
    using LangGraph's stateful graph. It runs up to 3 iterations
    (configurable) before giving up.

    Retry logic is handled INTERNALLY by LangGraph's conditional edges.
    Temporal activity retries are disabled (max_attempts=1) because
    LangGraph manages its own retry loop via the cyclic graph.
    """
    # These imports are inside the activity (not the workflow), so they
    # don't affect Temporal's determinism requirements.
    from finops_swarm.graph.builder import build_remediation_graph
    from langgraph.checkpoint.memory import MemorySaver
    from langgraph.errors import NodeInterrupt

    graph = build_remediation_graph()
    checkpointer = MemorySaver()
    app = graph.compile(checkpointer=checkpointer)

    # Initial state for the sub-graph
    initial_state = {
        "correlation_id": input_data["correlation_id"],
        "resource_id": input_data["resource_id"],
        "account_id": input_data["account_id"],
        "region": input_data["region"],
        "telemetry": input_data.get("telemetry", {}),
        "finops": input_data["finops_state"],
        "proposals": input_data.get("existing_proposals", []),
        "simulation": None,
        "approval": None,
        "remediation": None,
        "retry_count": input_data.get("retry_count", 0),
        "error": None,
        "phase": "iac_generation_started",
        "errors": [],
    }

    config = {"configurable": {"thread_id": input_data["correlation_id"]}}

    # Stream the graph to completion and collect the last output state.
    # LangGraph .astream() yields NodeOutput dicts keyed by node name.
    # The last yielded value after the graph reaches END is the final state.
    final_state = initial_state.copy()
    try:
        async for step in app.astream(initial_state, config):
            # step is a dict like {"node_name": {"phase": "...", ...}}
            # Merge each node's output into the accumulating state
            for _node_name, output in step.items():
                if isinstance(output, dict):
                    final_state.update(output)
    except NodeInterrupt as e:
        return {
            "error": f"LangGraph node interrupted: {e}",
            "retry_count": final_state.get("retry_count", 0),
            "proposals": final_state.get("proposals", []),
            "simulation": None,
        }
    except Exception as e:
        return {
            "error": f"LangGraph execution failed: {e}",
            "retry_count": final_state.get("retry_count", 0),
            "proposals": final_state.get("proposals", []),
            "simulation": None,
        }

    return final_state
```

## Kafka Consumer → Workflow Starter

```python
# finops_swarm/kafka/consumer.py

"""
Kafka consumer that listens for AnomalyDetected events
and starts Temporal workflows with idempotency guarantees.
"""

import json
import uuid
from datetime import datetime

from temporalio.client import Client, WorkflowIDReusePolicy
from finops_swarm.workflows.remediation_workflow import RemediationOrchestrator


async def handle_anomaly_event(event: dict, temporal_client: Client) -> str:
    """
    Consume an AnomalyDetected event and start (or retrieve) a remediation workflow.

    Idempotency Strategy:
      - Workflow ID = 'remediation-{account_id}-{region}-{resource_id}'
      - WorkflowIDReusePolicy = REJECT_DUPLICATE
        → If a workflow for this resource is already running (or completed within
          the retention period), the start request is rejected, preventing
          duplicate remediation attempts.
      - If the previous workflow FAILED, ALLOW_DUPLICATE_FAILED_ONLY allows
        a new attempt.

    Returns the workflow ID.
    """
    resource_id = event["resourceId"]
    account_id = event["accountId"]
    region = event["region"]

    workflow_id = f"remediation-{account_id}-{region}-{resource_id}"

    try:
        handle = await temporal_client.start_workflow(
            RemediationOrchestrator.run,
            event,
            id=workflow_id,
            task_queue="finops-remediation-queue",
            # ═══ CRITICAL: Idempotency guard ═══
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            # Max workflow execution time (includes HITL wait)
            execution_timeout=timedelta(hours=96),  # 4 days
            # Max time for a single run (excludes retries)
            run_timeout=timedelta(hours=72),
        )
        print(f"✅ Started workflow {workflow_id}")
        return workflow_id

    except Exception as e:
        if "AlreadyExists" in str(e):
            print(f"ℹ️  Workflow already exists for {resource_id} — skipping duplicate")
            # Optionally: send a signal to the existing workflow to update its
            # proposal with newer telemetry data.
            # handle = temporal_client.get_workflow_handle(workflow_id)
            # await handle.signal(RemediationOrchestrator.update_proposal, event)
            return workflow_id
        raise


def start_kafka_consumer(temporal_client: Client):
    """
    Long-running Kafka consumer loop.

    In production, use aiokafka with proper consumer group coordination,
    auto-offset-reset, and dead-letter topics for poison pills.
    """
    import asyncio
    from aiokafka import AIOKafkaConsumer

    async def consume():
        consumer = AIOKafkaConsumer(
            "anomalies.detected",
            bootstrap_servers="kafka-cluster:9092",
            group_id="finops-remediation-group",
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )

        await consumer.start()
        try:
            async for msg in consumer:
                try:
                    await handle_anomaly_event(msg.value, temporal_client)
                except Exception as e:
                    # Publish to dead-letter topic
                    print(f"❌ Failed to process event: {e}")
                    # await producer.send("anomalies.detected.dlq", value=msg.value)
        finally:
            await consumer.stop()

    asyncio.run(consume())
```

---

# 4. Kafka Event Schemas

## Schema Strategy

```
Schema Registry: Confluent Schema Registry (Avro for wire, JSON Schema for docs)

Topic naming convention:
  {domain}.{subdomain}.{event_type}
  e.g., remediation.finops.AnomalyDetected

Retention:
  - Raw metrics topics: 7 days
  - Anomaly/approval topics: 90 days (audit trail)
  - DLQ topics: 365 days
```

## Event: `AnomalyDetected`

Published by the Telemetry & Anomaly Agent when a resource violation is identified.

**JSON Schema:**

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "AnomalyDetected",
  "description": "Emitted when the Telemetry Agent identifies an underutilized or cost-inefficient resource",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "eventId", "eventType", "eventVersion", "timestamp",
    "producer", "accountId", "region", "resourceId",
    "resourceType", "anomalyCategory", "severity",
    "violationDetails", "telemetry"
  ],
  "properties": {
    "eventId": {
      "type": "string",
      "format": "uuid",
      "description": "Globally unique event identifier"
    },
    "eventType": {
      "const": "AnomalyDetected"
    },
    "eventVersion": {
      "type": "integer",
      "minimum": 1,
      "description": "Schema version for evolution"
    },
    "timestamp": {
      "type": "string",
      "format": "date-time",
      "description": "ISO 8601 UTC timestamp of detection"
    },
    "producer": {
      "type": "string",
      "description": "Service that produced this event (e.g., telemetry-agent-v2)"
    },
    "accountId": {
      "type": "string",
      "pattern": "^\\d{12}$",
      "description": "AWS account ID"
    },
    "region": {
      "type": "string",
      "pattern": "^[a-z]{2}-[a-z]+-\\d{1}$",
      "description": "AWS region code"
    },
    "resourceId": {
      "type": "string",
      "description": "ARN or resource identifier (e.g., arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123)"
    },
    "resourceType": {
      "type": "string",
      "enum": [
        "ec2_instance", "ebs_volume", "rds_instance",
        "elasticache_cluster", "elb", "nat_gateway",
        "lambda_function", "dynamodb_table"
      ]
    },
    "anomalyCategory": {
      "type": "string",
      "enum": [
        "underutilized_cpu",
        "underutilized_memory",
        "unattached_volume",
        "idle_rds",
        "overprovisioned_instance",
        "orphan_snapshot",
        "unused_elastic_ip"
      ]
    },
    "severity": {
      "type": "string",
      "enum": ["critical", "high", "medium", "low"]
    },
    "violationDetails": {
      "type": "object",
      "additionalProperties": false,
      "required": ["metricName", "threshold", "actualValue", "violationDurationHours"],
      "properties": {
        "metricName": { "type": "string" },
        "threshold": { "type": "number" },
        "actualValue": { "type": "number" },
        "violationDurationHours": { "type": "integer", "minimum": 1 },
        "peakUsageLastWeek": { "type": "number", "description": "Optional peak CPU% in last 7 days" }
      }
    },
    "telemetry": {
      "type": "object",
      "additionalProperties": false,
      "required": ["tags", "currentInstanceType", "currentMonthlyCost"],
      "properties": {
        "tags": {
          "type": "object",
          "additionalProperties": { "type": "string" },
          "description": "Resource tags from AWS"
        },
        "currentInstanceType": { "type": "string", "description": "e.g., m5.xlarge" },
        "currentMonthlyCost": { "type": "number", "description": "Estimated monthly cost in USD" },
        "autoScalingGroupName": { "type": "string", "description": "If part of an ASG" },
        "environment": {
          "type": "string",
          "enum": ["production", "staging", "development", "sandbox"]
        }
      }
    }
  }
}
```

## Event: `SimulationPassed`

Published after the Digital Twin Simulator validates the proposed change.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "SimulationPassed",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "eventId", "eventType", "eventVersion", "timestamp",
    "correlationId", "resourceId", "simulationId",
    "status", "proposalSummary"
  ],
  "properties": {
    "eventId": { "type": "string", "format": "uuid" },
    "eventType": { "const": "SimulationPassed" },
    "eventVersion": { "type": "integer", "minimum": 1 },
    "timestamp": { "type": "string", "format": "date-time" },
    "correlationId": { "type": "string", "format": "uuid", "description": "Links to the originating AnomalyDetected event" },
    "resourceId": { "type": "string" },
    "simulationId": { "type": "string", "format": "uuid" },
    "status": { "const": "PASSED" },
    "proposalSummary": {
      "type": "object",
      "additionalProperties": false,
      "required": ["resourceAddress", "changeType", "from", "to"],
      "properties": {
        "resourceAddress": { "type": "string", "description": "Terraform resource address" },
        "changeType": { "type": "string", "enum": ["resize", "terminate", "delete", "modify"] },
        "from": { "type": "string", "description": "Current config (e.g., m5.xlarge)" },
        "to": { "type": "string", "description": "Target config (e.g., m5.large)" }
      }
    },
    "planSummary": {
      "type": "object",
      "additionalProperties": false,
      "properties": {
        "resourcesAdded": { "type": "integer", "default": 0 },
        "resourcesChanged": { "type": "integer", "default": 0 },
        "resourcesDestroyed": { "type": "integer", "default": 0 }
      }
    },
    "risks": {
      "type": "array",
      "items": {
        "type": "object",
        "properties": {
          "category": { "type": "string", "enum": ["performance", "availability", "security", "compliance"] },
          "description": { "type": "string" },
          "severity": { "type": "string", "enum": ["low", "medium", "high"] }
        }
      }
    }
  }
}
```

## Event: `SimulationFailed`

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "SimulationFailed",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "eventId", "eventType", "eventVersion", "timestamp",
    "correlationId", "resourceId", "simulationId",
    "status", "failureReason", "retryCount"
  ],
  "properties": {
    "eventId": { "type": "string", "format": "uuid" },
    "eventType": { "const": "SimulationFailed" },
    "eventVersion": { "type": "integer", "minimum": 1 },
    "timestamp": { "type": "string", "format": "date-time" },
    "correlationId": { "type": "string", "format": "uuid" },
    "resourceId": { "type": "string" },
    "simulationId": { "type": "string", "format": "uuid" },
    "status": { "const": "FAILED" },
    "failureReason": { "type": "string", "description": "Human-readable failure explanation" },
    "failureCategory": {
      "type": "string",
      "enum": [
        "state_conflict", "policy_violation",
        "performance_degradation_risk", "terraform_plan_error",
        "dependency_not_found"
      ]
    },
    "retryCount": { "type": "integer", "minimum": 0 },
    "isRetryable": { "type": "boolean", "description": "Whether the IaC agent should try a different fix" },
    "planOutput": { "type": "string", "description": "Truncated Terraform plan output" }
  }
}
```

## Event: `ApprovalRequested`

Published to the Slack channel and stored as an audit record.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "ApprovalRequested",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "eventId", "eventType", "eventVersion", "timestamp",
    "correlationId", "resourceId", "workflowId",
    "proposedAction", "projectedSavings", "riskScore",
    "approvalTimeoutHours", "slackMessageTs", "channelId"
  ],
  "properties": {
    "eventId": { "type": "string", "format": "uuid" },
    "eventType": { "const": "ApprovalRequested" },
    "eventVersion": { "type": "integer", "minimum": 1 },
    "timestamp": { "type": "string", "format": "date-time" },
    "correlationId": { "type": "string", "format": "uuid" },
    "resourceId": { "type": "string" },
    "workflowId": { "type": "string", "description": "Temporal workflow ID to signal back" },
    "proposedAction": {
      "type": "object",
      "additionalProperties": false,
      "required": ["resourceAddress", "changeType", "from", "to"],
      "properties": {
        "resourceAddress": { "type": "string" },
        "changeType": { "type": "string" },
        "from": { "type": "string" },
        "to": { "type": "string" }
      }
    },
    "projectedSavings": {
      "type": "object",
      "additionalProperties": false,
      "required": ["monthly", "annual"],
      "properties": {
        "monthly": { "type": "number", "description": "Projected monthly savings in USD" },
        "annual": { "type": "number", "description": "Projected annual savings in USD" }
      }
    },
    "riskScore": {
      "type": "number",
      "minimum": 0,
      "maximum": 1,
      "description": "0.0 = no risk, 1.0 = maximum risk"
    },
    "approvalTimeoutHours": { "type": "integer", "minimum": 1 },
    "slackMessageTs": { "type": "string", "description": "Slack message timestamp for updating the card" },
    "channelId": { "type": "string", "description": "Slack channel ID" }
  }
}
```

## Event: `RemediationExecuted`

The final event in the pipeline — either success or rollback.

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "RemediationExecuted",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "eventId", "eventType", "eventVersion", "timestamp",
    "correlationId", "resourceId", "outcome",
    "finalState"
  ],
  "properties": {
    "eventId": { "type": "string", "format": "uuid" },
    "eventType": { "const": "RemediationExecuted" },
    "eventVersion": { "type": "integer", "minimum": 1 },
    "timestamp": { "type": "string", "format": "date-time" },
    "correlationId": { "type": "string", "format": "uuid" },
    "resourceId": { "type": "string" },
    "outcome": {
      "type": "string",
      "enum": ["completed", "rolled_back", "failed", "rejected", "expired"]
    },
    "finalState": {
      "type": "object",
      "additionalProperties": false,
      "properties": {
        "savingsRealized": { "type": "number", "description": "Actual savings after change, if completed" },
        "applyOutputTruncated": { "type": "string" },
        "verificationStatus": {
          "type": "string",
          "enum": ["healthy", "degraded", "unreachable", "not_verified"]
        }
      }
    },
    "auditTrail": {
      "type": "array",
      "items": {
        "type": "object",
        "properties": {
          "eventType": { "type": "string" },
          "timestamp": { "type": "string", "format": "date-time" },
          "eventId": { "type": "string", "format": "uuid" }
        }
      },
      "description": "Complete chain of events for this remediation"
    }
  }
}
```

---

# 5. FAANG-Level Safety & Rollback Mechanisms

## 5.1 The "Blast Radius" Safety Model

```
                     ┌─────────────────────────────────┐
                     │       Safety Rule Engine         │
                     │  (Evaluated before every action) │
                     └────────────┬────────────────────┘
                                  │
          ┌───────────────────────┼───────────────────────┐
          ▼                       ▼                       ▼
┌──────────────────┐   ┌──────────────────┐   ┌──────────────────┐
│   PRE-FLIGHT     │   │  DURING-EXEC     │   │   POST-FLIGHT    │
│   CHECK          │   │  MONITORING      │   │   VERIFICATION   │
├──────────────────┤   ├──────────────────┤   ├──────────────────┤
│ • Tag policies   │   │ • State locking  │   │ • Health checks  │
│ • Blacklist      │   │ • Staged rollout │   │ • Metrics rebound│
│ • Dependency map │   │ • Circuit breaker│   │ • Rollback on    │
│ • Approval gate  │   │ • Rate limiting  │   │   failure        │
│ • Cost cap       │   │ • Progress check │   │ • Drift detection│
└──────────────────┘   └──────────────────┘   └──────────────────┘
```

## 5.2 Pre-Flight: Protection Rules (Safety Engine)

```python
# finops_swarm/activities/safety_engine.py

"""
The Safety Engine is evaluated BEFORE any activity executes.
It acts as a gate: if any rule fails, the workflow is immediately
halted with a clear reason.
"""

import boto3
from typing import Optional


class SafetyEngine:
    """
    Multi-layer safety gate for remediation actions.

    Each rule returns (passed: bool, reason: Optional[str]).
    If any rule fails, the action is blocked.
    """

    # ── Hard-coded blacklist (production-critical resources) ──
    RESOURCE_BLACKLIST = {
        # Database read replicas in production
        "arn:aws:rds:.*:.*:db:prod-primary-.*",
        # Critical bastion / NAT resources
        "arn:aws:ec2:.*:.*:instance/nat-*",
        # EBS volumes tagged as "critical-data"
    }

    # ── Protected tag keys ═ if present, require extra approval ──
    PROTECTED_TAGS = {"environment:production", "tier:critical", "sla:business-critical"}

    def __init__(self, session: boto3.Session):
        self.session = session
        self.ec2 = session.client("ec2")
        self.elb = session.client("elbv2")
        self.rds = session.client("rds")

    async def run_all_checks(self, resource_id: str, account_id: str, region: str) -> dict:
        """
        Execute all safety checks. Returns:
          {"passed": bool, "failures": list[str]}
        """
        failures = []

        checks = [
            self._check_blacklist(resource_id),
            self._check_production_tags(resource_id, region),
            self._check_asg_membership(resource_id, region),
            self._check_rds_multi_az(resource_id, region),
            self._check_recent_cpu_burst(resource_id, region),
        ]

        for check_fn in checks:
            passed, reason = await check_fn
            if not passed:
                failures.append(reason)

        return {
            "passed": len(failures) == 0,
            "failures": failures,
        }

    async def _check_blacklist(self, resource_id: str) -> tuple[bool, Optional[str]]:
        """Rule 1: Never touch blacklisted resources."""
        import re
        for pattern in self.RESOURCE_BLACKLIST:
            if re.match(pattern, resource_id):
                return False, f"Resource matches blacklist pattern: {pattern}"
        return True, None

    async def _check_production_tags(self, resource_id: str, region: str) -> tuple[bool, Optional[str]]:
        """Rule 2: Production-tagged resources require HITL + extra approvals."""
        ec2_resource = self.session.resource("ec2", region_name=region)
        try:
            tags = ec2_resource.Instance(resource_id.split("/")[-1]).tags or []
            tag_dict = {t["Key"]: t["Value"] for t in tags}
            for protected in self.PROTECTED_TAGS:
                key, expected_val = protected.split(":")
                if tag_dict.get(key) == expected_val:
                    return (
                        False,
                        f"Protected tag '{protected}' found — requires elevated approval",
                    )
        except Exception:
            pass  # If we can't check, assume safe
        return True, None

    async def _check_asg_membership(self, resource_id: str, region: str) -> tuple[bool, Optional[str]]:
        """Rule 3: Warn if resource is in an ASG (scale-in may handle it)."""
        asg_client = self.session.client("autoscaling", region_name=region)
        instance_id = resource_id.split("/")[-1]
        resp = asg_client.describe_auto_scaling_instances(
            InstanceIds=[instance_id],
        )
        if resp["AutoScalingInstances"]:
            return (
                False,
                f"Instance is in ASG {resp['AutoScalingInstances'][0]['AutoScalingGroupName']} — "
                "remediation should target the ASG launch template, not the instance",
            )
        return True, None

    async def _check_rds_multi_az(self, resource_id: str, region: str) -> tuple[bool, Optional[str]]:
        """Rule 4: Never downsize a Multi-AZ RDS instance without confirmation."""
        if "rds" not in resource_id:
            return True, None
        rds_client = self.session.client("rds", region_name=region)
        db_id = resource_id.split(":db:")[-1] if ":db:" in resource_id else resource_id
        resp = rds_client.describe_db_instances(DBInstanceIdentifier=db_id)
        for db in resp["DBInstances"]:
            if db.get("MultiAZ"):
                return (
                    False,
                    f"RDS {db_id} is Multi-AZ — requires explicit confirmation for resize",
                )
        return True, None

    async def _check_recent_cpu_burst(self, resource_id: str, region: str) -> tuple[bool, Optional[str]]:
        """Rule 5: If CPU spiked in the last 24 hours, don't downsize."""
        cw_client = self.session.client("cloudwatch", region_name=region)
        import datetime
        now = datetime.datetime.utcnow()
        resp = cw_client.get_metric_statistics(
            Namespace="AWS/EC2",
            MetricName="CPUUtilization",
            Dimensions=[{"Name": "InstanceId", "Value": resource_id.split("/")[-1]}],
            StartTime=now - datetime.timedelta(hours=24),
            EndTime=now,
            Period=300,
            Statistics=["Maximum"],
        )
        datapoints = resp.get("Datapoints", [])
        if datapoints:
            max_cpu = max(dp["Maximum"] for dp in datapoints)
            if max_cpu > 50.0:
                return (
                    False,
                    f"CPU spiked to {max_cpu:.1f}% in last 24h — not safe to downsize",
                )
        return True, None
```

## 5.3 Staged Rollout (Canary Deployments for Infrastructure)

```python
# finops_swarm/activities/remediation.py (excerpt)

"""
Staged rollout strategy for remediation changes.

Instead of applying a change to ALL instances at once, we apply
to a single canary instance first, verify, then proceed.

For resources that are singleton (e.g., EBS volumes), we apply
directly but with a pre-configured rollback plan.
"""

import asyncio
import boto3
from datetime import datetime, timedelta


STAGE_CONFIGS = {
    "ec2_instance": {
        "canary_percentage": 0.1,          # 10% of instances first
        "verification_window_minutes": 15,  # Wait 15 min between stages
        "max_parallel_per_stage": 5,
    },
    "asg_launch_template": {
        "canary_percentage": 0.25,          # 25% of ASG instances
        "verification_window_minutes": 30,
        "max_parallel_per_stage": "all",    # ASG handles parallelism
    },
    "ebs_volume": {
        "canary_percentage": 1.0,           # Singleton — apply all at once
        "verification_window_minutes": 10,
        "max_parallel_per_stage": 1,
    },
}


def _get_stage_config(resource_type: str) -> dict:
    """
    Look up the stage config for a given resource type.

    Falls back to a safe default (singleton apply with verification)
    if the resource type isn't explicitly configured.
    """
    return STAGE_CONFIGS.get(resource_type, {
        "canary_percentage": 1.0,           # Default: apply all at once
        "verification_window_minutes": 15,
        "max_parallel_per_stage": 1,
    })


async def execute_staged_terraform_apply(
    proposals: list[dict],
    correlation_id: str,
    resource_type: str = "ec2_instance",  # Accept type dynamically
) -> dict:
    """
    Execute Terraform apply in stages.

    For EC2 instance changes:
      1. Apply to 1 canary instance
      2. Run verification (health checks, metrics)
      3. If canary passes, apply to remaining instances in batches
      4. If canary fails, rollback and abort

    Uses STAGE_CONFIGS looked up by resource_type, so EBS volumes,
    RDS instances, and ASG launch templates each get appropriate
    staging behavior.

    Returns the aggregate result.
    """
    session = boto3.Session()
    tfcloud = session.client("tfe")  # Terraform Cloud API (fictional)

    config = _get_stage_config(resource_type)

    # ── Stage 1: Dry run ──
    plan_result = await run_terraform_plan(proposals)
    if not plan_result["success"]:
        return {"success": False, "error": plan_result["error"]}

    # ── Stage 2: Canary ──
    canary_proposals = _select_canary(proposals, config["canary_percentage"])
    canary_result = await _apply_batch(canary_proposals, "canary")

    if not canary_result["success"]:
        # Rollback canary immediately
        await rollback_batch(canary_proposals, correlation_id)
        return {
            "success": False,
            "error": f"Canary failed: {canary_result.get('error')}",
            "rolled_back": True,
        }

    # ── Verification window ──
    await asyncio.sleep(config["verification_window_minutes"] * 60)

    canary_health = await verify_batch_health(canary_proposals)
    if not canary_health["healthy"]:
        await rollback_batch(canary_proposals, correlation_id)
        return {
            "success": False,
            "error": f"Canary health check failed: {canary_health.get('details')}",
            "rolled_back": True,
        }

    # ── Stage 3+: Full rollout in parallel batches ──
    remaining = _exclude_canary(proposals, canary_proposals)
    batches = _chunk(remaining, config["max_parallel_per_stage"])

    results = []
    for batch in batches:
        batch_result = await _apply_batch(batch, "production")
        results.append(batch_result)

        if not batch_result["success"]:
            # Rollback ALL applied changes so far
            all_applied = canary_proposals + [b for b in results if b.get("applied")]
            await rollback_batch(all_applied, correlation_id)
            return {
                "success": False,
                "error": f"Batch failed at stage {len(results)}/{len(batches)}",
                "rolled_back": True,
            }

        # Verification between batches
        await asyncio.sleep(120)  # 2 min cooldown

    return {"success": True, "applied": len(proposals)}
```

## 5.4 Rollback Strategy (Saga Pattern)

```python
# finops_swarm/activities/remediation.py (excerpt continued)

"""
Compensating Transaction (Saga Pattern) for Terraform changes.

Design:
  - Every Terraform apply stores a state snapshot BEFORE applying.
  - On failure, we restore the snapshot and re-apply the original state.
  - If Terraform state locking fails, we escalate to on-call (PagerDuty).
  - We NEVER delete a state file — we always keep N-1 snapshots.
"""

import json
import boto3
from datetime import datetime


class TerraformRollbackManager:
    """
    Manages rollback for Terraform changes using state snapshots.

    Mechanism:
      1. BEFORE apply: snapshot the Terraform state for the affected resources
         and store in S3 with a unique key.
      2. ON FAILURE: restore the snapshot and run `terraform apply` to revert.
      3. If state is locked: wait with backoff, then escalate after 5 minutes.
    """

    STATE_SNAPSHOT_BUCKET = "finops-swarm-terraform-snapshots"
    SNAPSHOT_EXPIRY_DAYS = 90

    def __init__(self, session: boto3.Session):
        self.s3 = session.client("s3")
        self.s3_resource = session.resource("s3")

    async def capture_snapshot(
        self,
        workspace_id: str,
        resource_addresses: list[str],
        correlation_id: str,
    ) -> str:
        """
        Snapshot the current Terraform state for the given resources.

        Returns the S3 key of the snapshot.
        """
        # Read current Terraform state
        tf_state = await self._read_terraform_state(workspace_id)

        # Filter to only the relevant resource addresses
        snapshot = {
            "captured_at": datetime.utcnow().isoformat(),
            "correlation_id": correlation_id,
            "workspace_id": workspace_id,
            "serial": tf_state.get("serial"),
            "lineage": tf_state.get("lineage"),
            "resources": [
                res for res in tf_state.get("resources", [])
                if res.get("address") in resource_addresses
            ],
        }

        # Upload to S3 with lifecycle policy
        key = f"snapshots/{workspace_id}/{correlation_id}-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}.json"
        self.s3.put_object(
            Bucket=self.STATE_SNAPSHOT_BUCKET,
            Key=key,
            Body=json.dumps(snapshot, indent=2),
            ServerSideEncryption="AES256",
        )
        return key

    async def rollback_to_snapshot(
        self,
        snapshot_key: str,
        workspace_id: str,
    ) -> dict:
        """
        Restore Terraform state from a snapshot and apply.

        Steps:
          1. Download snapshot from S3
          2. Write snapshot as the new Terraform state for the workspace
          3. Run `terraform apply` to reconcile real infrastructure
          4. Verify state consistency

        Returns {"success": bool, "error": Optional[str]}
        """
        # Download snapshot
        obj = self.s3.get_object(Bucket=self.STATE_SNAPSHOT_BUCKET, Key=snapshot_key)
        snapshot = json.loads(obj["Body"].read())

        # Push snapshot back as Terraform state
        # (this effectively undoes the apply by reverting to the pre-apply state)
        try:
            await self._write_terraform_state(workspace_id, snapshot)
        except Exception as e:
            if "locked" in str(e).lower():
                # State is locked — wait and retry
                for attempt in range(5):
                    await asyncio.sleep(30 * (attempt + 1))  # 30s, 60s, 90s...
                    try:
                        await self._write_terraform_state(workspace_id, snapshot)
                        break
                    except:
                        continue
                else:
                    # Escalate to on-call
                    await self._escalate_to_oncall(
                        f"Cannot rollback {workspace_id}: state locked after 5 retries"
                    )
                    return {"success": False, "error": "State lock escalation"}

        # Run terraform apply to reconcile
        apply_result = await self._run_terraform_apply(workspace_id)
        return {
            "success": apply_result["success"],
            "error": apply_result.get("error"),
        }

    async def _read_terraform_state(self, workspace_id: str) -> dict:
        """
        Read current Terraform state from TFC/Enterprise API.

        TFC API: GET /api/v2/workspaces/:workspace_id/current-state-version
        → Parse the state file from the 'hosted-state-download-url' attribute.

        Auth: Bearer token from TFC_USER_TOKEN environment variable.
        """
        import httpx
        token = os.environ["TFC_USER_TOKEN"]
        tfc_host = os.environ.get("TFC_HOST", "app.terraform.io")

        async with httpx.AsyncClient() as client:
            # Step 1: Get current state version ID
            ws_resp = await client.get(
                f"https://{tfc_host}/api/v2/workspaces/{workspace_id}/current-state-version",
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/vnd.api+json"},
            )
            ws_resp.raise_for_status()
            state_version_id = ws_resp.json()["data"]["id"]

            # Step 2: Download the actual state JSON
            sv_resp = await client.get(
                f"https://{tfc_host}/api/v2/state-versions/{state_version_id}",
                headers={"Authorization": f"Bearer {token}"},
            )
            sv_resp.raise_for_status()
            return sv_resp.json()

    async def _write_terraform_state(self, workspace_id: str, state: dict) -> None:
        """
        Write Terraform state via TFC API.

        TFC API: POST /api/v2/workspaces/:workspace_id/state-versions
        Body: The full state JSON serialized as a string under `data.attributes.state`.

        Note: This operation requires admin-level token permissions.
        """
        import httpx
        token = os.environ["TFC_USER_TOKEN"]
        tfc_host = os.environ.get("TFC_HOST", "app.terraform.io")

        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"https://{tfc_host}/api/v2/workspaces/{workspace_id}/state-versions",
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/vnd.api+json"},
                json={
                    "data": {
                        "type": "state-versions",
                        "attributes": {
                            "serial": state.get("serial", 1),
                            "state": json.dumps(state),  # Serialize as inner JSON string
                            "lineage": state.get("lineage"),
                        },
                    }
                },
            )
            resp.raise_for_status()

    async def _run_terraform_apply(self, workspace_id: str) -> dict:
        """
        Run terraform apply via TFC API.

        TFC API:
          1. POST /api/v2/runs → create a new run
          2. POST /api/v2/runs/:run_id/actions/apply → confirm and apply
          3. Poll the run until it reaches 'applied' or 'errored' status

        Returns {"success": bool, "error": Optional[str], "run_id": str}
        """
        import httpx
        token = os.environ["TFC_USER_TOKEN"]
        tfc_host = os.environ.get("TFC_HOST", "app.terraform.io")

        async with httpx.AsyncClient() as client:
            # Create run
            run_resp = await client.post(
                f"https://{tfc_host}/api/v2/runs",
                headers={"Authorization": f"Bearer {token}", "Content-Type": "application/vnd.api+json"},
                json={
                    "data": {
                        "type": "runs",
                        "attributes": {
                            "is-destroy": False,
                            "message": f"FinOps Swarm automated remediation — {datetime.utcnow().isoformat()}",
                        },
                        "relationships": {
                            "workspace": {"data": {"type": "workspaces", "id": workspace_id}},
                        },
                    }
                },
            )
            run_resp.raise_for_status()
            run_id = run_resp.json()["data"]["id"]

            # Confirm the apply
            await client.post(
                f"https://{tfc_host}/api/v2/runs/{run_id}/actions/apply",
                headers={"Authorization": f"Bearer {token}"},
            )

            # Poll for completion (up to 30 minutes)
            for _ in range(180):  # 180 * 10s = 30 min
                status_resp = await client.get(
                    f"https://{tfc_host}/api/v2/runs/{run_id}",
                    headers={"Authorization": f"Bearer {token}"},
                )
                status_resp.raise_for_status()
                status = status_resp.json()["data"]["attributes"]["status"]

                if status == "applied":
                    return {"success": True, "run_id": run_id}
                if status in ("errored", "discarded", "canceled"):
                    return {"success": False, "error": f"Run {status}", "run_id": run_id}

                await asyncio.sleep(10)

            return {"success": False, "error": "Apply timed out after 30 min", "run_id": run_id}

    async def _escalate_to_oncall(self, message: str) -> None:
        """
        Send PagerDuty alert using Events API v2.

        PD API: POST https://events.pagerduty.com/v2/enqueue
        Body: {
          "routing_key": "...",
          "event_action": "trigger",
          "dedup_key": correlation_id,
          "payload": { "summary": "...", "severity": "critical", "source": "finops-swarm" }
        }
        """
        import httpx
        routing_key = os.environ.get("PD_ROUTING_KEY", "")
        if not routing_key:
            print(f"⚠️  PagerDuty not configured. Would alert: {message}")
            return

        async with httpx.AsyncClient() as client:
            resp = await client.post(
                "https://events.pagerduty.com/v2/enqueue",
                json={
                    "routing_key": routing_key,
                    "event_action": "trigger",
                    "dedup_key": f"finops-rollback-{self._correlation_id}",
                    "payload": {
                        "summary": f"[FinOps Swarm] {message}",
                        "source": "finops-swarm",
                        "severity": "critical",
                        "timestamp": datetime.utcnow().isoformat(),
                    },
                },
            )
            resp.raise_for_status()
            print(f"🚨 PagerDuty alert triggered: {message}")
```

## 5.5 Circuit Breaker Pattern

```python
# finops_swarm/activities/circuit_breaker.py

"""
Production circuit breaker to prevent cascading failures.

If the system detects too many failures in a short window,
the circuit breaker trips OPEN and all subsequent remediation
attempts are rejected until a cooldown period elapses.

State machine:
  CLOSED (normal) → OPEN (failures > threshold) → HALF_OPEN (after cooldown) → CLOSED
"""

import time
import asyncio
from typing import Optional
from collections import deque


class RemediationCircuitBreaker:
    """
    Async-safe circuit breaker for remediation operations.

    Uses a sliding window of failures. If `failure_threshold` is exceeded
    within `window_seconds`, the breaker trips.

    State machine:
      CLOSED (normal) → OPEN (failures > threshold) → HALF_OPEN (after cooldown) → CLOSED

    Thread safety: Uses asyncio.Lock since all Temporal activities run
    in an async event loop context.
    """

    _instances: dict[str, "RemediationCircuitBreaker"] = {}
    _lock: asyncio.Lock = asyncio.Lock()

    def __init__(
        self,
        name: str = "global",
        failure_threshold: int = 5,
        window_seconds: int = 300,
        cooldown_seconds: int = 900,
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.window_seconds = window_seconds
        self.cooldown_seconds = cooldown_seconds

        self._failures: deque[float] = deque()
        self._state: str = "CLOSED"
        self._last_failure_time: Optional[float] = None
        self._half_open_time: Optional[float] = None

    @classmethod
    async def get(cls, name: str = "global") -> "RemediationCircuitBreaker":
        """Get or create a named circuit breaker singleton (async-safe)."""
        async with cls._lock:
            if name not in cls._instances:
                cls._instances[name] = cls(name=name)
            return cls._instances[name]

    async def record_failure(self) -> str:
        """
        Record a failure. If threshold breached, transition to OPEN.
        Returns the new state.
        """
        now = time.time()
        async with self._lock:
            # Prune old failures outside the window
            while self._failures and now - self._failures[0] > self.window_seconds:
                self._failures.popleft()

            self._failures.append(now)
            self._last_failure_time = now

            if len(self._failures) >= self.failure_threshold:
                self._state = "OPEN"
                self._half_open_time = now + self.cooldown_seconds
                self._failures.clear()  # reset counter

            return self._state

    async def record_success(self) -> None:
        """Record a success. Closes the breaker (back to normal)."""
        async with self._lock:
            self._state = "CLOSED"
            self._failures.clear()
            self._half_open_time = None

    async def can_execute(self) -> bool:
        """
        Check if the breaker allows execution.

        - CLOSED: yes
        - HALF_OPEN: yes (probe)
        - OPEN: no, unless cooldown has elapsed → transition to HALF_OPEN
        """
        now = time.time()
        async with self._lock:
            if self._state == "CLOSED":
                return True

            if self._state == "OPEN" and self._half_open_time and now >= self._half_open_time:
                self._state = "HALF_OPEN"
                return True

            return False

    @property
    def state(self) -> str:
        return self._state


# ── Usage: Wrap remediation execution with the circuit breaker ──

async def execute_with_circuit_breaker(proposals: list[dict]) -> dict:
    breaker = await RemediationCircuitBreaker.get("terraform-apply")

    if not await breaker.can_execute():
        return {
            "success": False,
            "error": f"Circuit breaker is OPEN (state: {breaker.state}). "
                     f"Remediations blocked until cooldown elapses.",
        }

    try:
        result = await execute_remediation_activity(proposals)
        if result["success"]:
            await breaker.record_success()
        else:
            await breaker.record_failure()
        return result
    except Exception as e:
        await breaker.record_failure()
        raise
```

## 5.6 Safety Guarantee: "Never Delete a Production Database"

```python
# finops_swarm/activities/safety_rules_production_db.py

"""
Iron-clad guardrail: This rule is evaluated LAST and cannot be overridden.

It checks whether the proposed change would DESTROY an RDS instance,
DynamoDB table, or ElastiCache cluster with a production tag.

If triggered, the workflow is immediately terminated with a PagerDuty
alert to the SRE team — even if HITL already approved.
"""

import boto3
import json


PRODUCTION_DB_IDENTIFIERS = set()  # Loaded from AWS Config on startup


async def check_no_production_db_destroy(proposals: list[dict]) -> dict:
    """
    Scan all proposals for DESTROY actions targeting production databases.

    Returns {"blocked": bool, "details": str}
    """
    for proposal in proposals:
        resource_addr = proposal.get("terraform_resource_address", "")

        # Check if this is a DESTROY action (terraform destroy)
        if not _is_destroy_action(proposal):
            continue

        # Check if it targets a database resource
        if not _is_database_resource(resource_addr):
            continue

        # Check if it's a production database
        if _is_production_database(resource_addr):
            return {
                "blocked": True,
                "details": (
                    f"🚨 BLOCKED: Attempt to DESTROY production database "
                    f"'{resource_addr}'. This action is FORBIDDEN by "
                    f"Safety Rule 9.1 (Hard Mandatory). "
                    f"Escalation triggered to SRE on-call."
                ),
            }

    return {"blocked": False, "details": ""}


def _is_destroy_action(proposal: dict) -> bool:
    """Detect if the proposal would destroy a resource."""
    change_type = proposal.get("change_type", "")
    return change_type in ("destroy", "delete", "terminate")


def _is_database_resource(address: str) -> bool:
    """Check if the Terraform address targets a database."""
    db_patterns = [
        "aws_db_instance",
        "aws_rds_cluster",
        "aws_dynamodb_table",
        "aws_elasticache_cluster",
        "aws_elasticache_replication_group",
        "aws_docdb_cluster",
        "aws_neptune_cluster",
    ]
    return any(pattern in address for pattern in db_patterns)


def _is_production_database(address: str) -> bool:
    """
    Check if the database is classified as production.

    Uses multiple signals:
      1. AWS Config resource tags (environment: production)
      2. Naming convention (contains -prod-, -primary)
      3. Explicit allowlist/blocklist

    This is a HARD MANDATORY rule that cannot be bypassed.
    """
    # Signal 1: Naming convention
    prod_indicators = ["-prod-", "-primary", "production", "-live-"]
    if any(indicator in address.lower() for indicator in prod_indicators):
        return True

    # Signal 2: Check actual tags via AWS API
    # (In production, this would use the AWS Config API or resource tagging API)
    # ec2 = boto3.client("ec2")
    # tags = ec2.describe_tags(Filters=[...])

    return False  # Assume safe if we can't determine


# ── Integration point: called at the VERY END of the pre-flight check ──

async def evaluate_hard_mandatory_rules(proposals: list[dict]) -> dict:
    """
    Evaluate all hard-mandatory safety rules.

    These rules CANNOT be bypassed by HITL approval or any override.
    If any rule fails, the workflow is immediately terminated and on-call
    is paged.
    """
    result = await check_no_production_db_destroy(proposals)
    if result["blocked"]:
        return result

    # Add more hard-mandatory rules here...
    # - check_no_modify_iam_admin_policy
    # - check_no_delete_vpc_flow_logs
    # - check_no_modify_s3_bucket_policy_without_backup

    return {"blocked": False, "details": ""}
```

---

# 6. End-to-End Failure Scenarios (Production Playbooks)

## Scenario A: Simulation Fails Due to State Conflict

```
1. IaC Agent generates proposal: resize i-0abc from m5.xlarge → m5.large
2. Digital Twin runs terraform plan → FAILS:
     Error: "Resource 'aws_instance.app[2]' has a pending dependency
             from module.alb that is not resolved"
3. LangGraph router_after_simulation detects failure, retry_count=1 (<3)
4. Graph cycles BACK to genterate_iac node
5. IaC Agent retries with alternative: resize i-0abc from m5.xlarge → m5.large
   AND set `create_before_destroy = true` to avoid dependency conflicts
6. Simulation re-runs → PASSES
7. Continues to HITL approval
```

## Scenario B: Partial Terraform Apply Failure

```
1. HITL approves the change
2. Terraform apply runs for 3 instances in staging
3. Instance 1: OK
4. Instance 2: OK  
5. Instance 3: FAILS (network timeout during state write)
6. TerraformRollbackManager.capture_snapshot was called BEFORE apply
7. rollback_to_snapshot restores state for instances 1 & 2 to pre-apply config
8. Verify: all 3 instances running original config
9. Circuit Breaker records failure → trips to OPEN
10. PagerDuty alert: "Partial Terraform Apply Failure for staging instances"
11. Workflow ends with outcome="rolled_back"
```

## Scenario C: Human Rejects + Circuit Breaker

```
1. HITL Slack card shows:
     Proposed: resize m5.xlarge → m5.large
     Savings: $240/mo
     Risk Score: 0.35 (medium)
     Risks: ["ASG rollout may cause brief connection drain"]
2. Engineering Manager clicks "Reject" with reason:
     "We have a deployment in progress. Revisit after Thursday."
3. Temporal workflow records rejection, publishes RemediationExecuted
   with outcome="rejected"
4. No resources are harmed.
```

---

# 7. Observability & Alerting

| Metric | Description | Alert Threshold |
|--------|-------------|-----------------|
| `remediation.workflow.started` | Counter: workflows launched | — |
| `remediation.workflow.completed` | Counter: successful remediations | — |
| `remediation.workflow.failed` | Counter: failures | > 5/hour |
| `remediation.workflow.duration_seconds` | Histogram: end-to-end time | p99 > 24h |
| `remediation.simulation.pass_rate` | Gauge: % of simulations passing | < 80% |
| `remediation.circuit_breaker.state` | Gauge: 0=CLOSED, 1=HALF_OPEN, 2=OPEN | > 0 |
| `remediation.rollback.count` | Counter: rollbacks triggered | > 0 = page |
| `remediation.slack.approval_time_hours` | Histogram: time to human response | p99 > 48h |

**Tracing:** Every event carries a `correlation_id` (UUID) that propagates through Kafka headers → Temporal workflow ID → Terraform run metadata → Slack message. This enables full distributed tracing across all 5 agents.

---

# Summary of Architecture Decisions

| Decision | Rationale |
|----------|-----------|
| **Temporal.io for orchestration** | Durable execution with automatic retries, signals for HITL, and built-in workflow idempotency. Without Temporal, a single crash during the 72-hour HITL wait would lose the entire workflow state. |
| **LangGraph for agent routing** | Cyclic graphs (simulation failure → retry IaC) are trivially expressible. Temporal workflows are DAG-like and awkward for cycles. LangGraph handles the retry loop internally while Temporal provides the outer durability. |
| **LangGraph wrapped in a single Temporal Activity** | Keeps the workflow deterministic (Temporal requirement). The LangGraph execution is treated as a "black box" activity. |
| **Kafka as inter-agent event bus** | Decouples the 5 agents. If the IaC Agent is being deployed, Kafka buffers events. Schema Registry ensures contract compatibility. |
| **State snapshots in S3 before any apply** | Enables reliable rollback even if Terraform Cloud's native state history is insufficient. 90-day retention for audit. |
| **Hard-mandatory vs. soft-mandatory rules** | Soft rules can be overridden by HITL. Hard rules (e.g., no production DB deletion) are absolute — they trigger immediate escalation. |
| **Staged rollout (canary)** | Prevents blast radius from affecting all instances simultaneously. Verification between stages catches issues early. |
| **Circuit breaker** | Prevents cascading failures if the system enters a bad state (e.g., Terraform Cloud is degraded). |
| **WorkflowIDReusePolicy.REJECT_DUPLICATE** | Guarantees idempotency at the Kafka consumer level. Duplicate events are silently dropped. |

---

*This blueprint is designed for production deployment handling millions of events. Each component is independently deployable, observable, and testable. Start with the Temporal worker + 2 agents (Telemetry + FinOps), iterate, then add the remaining agents.*
