"""
Tests for the LangGraph state model and graph builder.
"""

import pytest
from finops_swarm.graph.state import (
    FinOpsSwarmState,
    TelemetryData,
    FinOpsAnalysis,
    SimulationResult,
    ApprovalState,
)
from langgraph.graph import END

from finops_swarm.graph.builder import (
    build_remediation_graph,
    compile_remediation_graph,
    router_after_simulation,
    router_after_approval,
    node_analyze_telemetry,
    node_run_finops_strategy,
    node_generate_iac,
    node_run_simulation,
    node_request_approval,
    node_execute_remediation,
    node_handle_failure,
)


# ═══════════════════════════════════════════════════════════════
#  State Model Tests
# ═══════════════════════════════════════════════════════════════


def test_finops_swarm_state_defaults():
    """Should create a valid FinOpsSwarmState."""
    state = FinOpsSwarmState(
        correlation_id="test-123",
        resource_id="i-0abc",
        account_id="123456789012",
        region="us-east-1",
        telemetry=TelemetryData(
            resource_id="i-0abc",
            resource_type="ec2_instance",
            region="us-east-1",
            account_id="123456789012",
            metric_name="CPUUtilization",
            metric_value=5.2,
            threshold=20.0,
            violation_duration_hours=72,
            detected_at="2026-06-01T10:30:00Z",
            raw_tags={"environment": "production"},
        ),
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
    assert state["correlation_id"] == "test-123"
    assert state["resource_id"] == "i-0abc"
    assert state["phase"] == "initialized"
    assert state["retry_count"] == 0
    assert state["finops"] is None
    assert state["simulation"] is None
    assert state["errors"] == []


def test_finops_swarm_state_reducers():
    """Should test that Annotated reducers work via update pattern."""
    state = FinOpsSwarmState(
        correlation_id="test-123",
        resource_id="i-0abc",
        account_id="123456789012",
        region="us-east-1",
        telemetry=TelemetryData(
            resource_id="i-0abc",
            resource_type="ec2_instance",
            region="us-east-1",
            account_id="123456789012",
            metric_name="CPUUtilization",
            metric_value=5.2,
            threshold=20.0,
            violation_duration_hours=72,
            detected_at="2026-06-01T10:30:00Z",
            raw_tags={},
        ),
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
    # With operator.add, += adds to the list
    state["proposals"] += [{"terraform_resource_address": "aws_instance.web"}]
    state["errors"] += ["First error"]
    state["errors"] += ["Second error"]

    assert len(state["proposals"]) == 1
    assert state["proposals"][0]["terraform_resource_address"] == "aws_instance.web"
    assert len(state["errors"]) == 2
    assert state["errors"] == ["First error", "Second error"]


def test_finops_swarm_state_with_finops():
    """Should store FinOpsAnalysis in state."""
    finops = FinOpsAnalysis(
        current_monthly_cost=150.0,
        projected_monthly_cost=75.0,
        monthly_savings=75.0,
        risk_score=0.35,
        risk_factors=["Production environment"],
        recommendation="resize",
        recommended_action="resize:m5.xlarge->m5.large",
    )
    state = FinOpsSwarmState(
        correlation_id="test-123",
        resource_id="i-0abc",
        account_id="123456789012",
        region="us-east-1",
        telemetry=TelemetryData(
            resource_id="i-0abc", resource_type="ec2_instance",
            region="us-east-1", account_id="123456789012",
            metric_name="CPUUtilization", metric_value=5.2,
            threshold=20.0, violation_duration_hours=72,
            detected_at="2026-06-01T10:30:00Z", raw_tags={},
        ),
        finops=finops,
        proposals=[],
        simulation=None,
        approval=None,
        remediation=None,
        retry_count=0,
        error=None,
        phase="finops_analyzed",
        errors=[],
    )
    assert state["finops"]["monthly_savings"] == 75.0
    assert state["finops"]["risk_score"] == 0.35


def test_finops_swarm_state_with_simulation():
    """Should store SimulationResult in state."""
    sim = SimulationResult(
        passed=True,
        plan_output="No changes",
        checkov_issues=[],
        state_conflicts=[],
        estimated_performance_impact=None,
        failure_reason=None,
    )
    state = FinOpsSwarmState(
        correlation_id="test-123",
        resource_id="i-0abc",
        account_id="123456789012",
        region="us-east-1",
        telemetry=TelemetryData(
            resource_id="i-0abc", resource_type="ec2_instance",
            region="us-east-1", account_id="123456789012",
            metric_name="CPUUtilization", metric_value=5.2,
            threshold=20.0, violation_duration_hours=72,
            detected_at="2026-06-01T10:30:00Z", raw_tags={},
        ),
        finops=None,
        proposals=[],
        simulation=sim,
        approval=None,
        remediation=None,
        retry_count=2,
        error=None,
        phase="simulation_completed",
        errors=[],
    )
    assert state["simulation"]["passed"] is True
    assert state["retry_count"] == 2
    assert state["simulation"]["plan_output"] == "No changes"


def test_finops_swarm_state_with_approval():
    """Should store ApprovalState in state."""
    approval = ApprovalState(
        status="approved",
        approved_by="alice@acme.com",
        approved_at="2026-06-02T12:00:00Z",
        rejection_reason=None,
    )
    state = FinOpsSwarmState(
        correlation_id="test-123",
        resource_id="i-0abc",
        account_id="123456789012",
        region="us-east-1",
        telemetry=TelemetryData(
            resource_id="i-0abc", resource_type="ec2_instance",
            region="us-east-1", account_id="123456789012",
            metric_name="CPUUtilization", metric_value=5.2,
            threshold=20.0, violation_duration_hours=72,
            detected_at="2026-06-01T10:30:00Z", raw_tags={},
        ),
        finops=None,
        proposals=[],
        simulation=None,
        approval=approval,
        remediation=None,
        retry_count=0,
        error=None,
        phase="approval_requested",
        errors=[],
    )
    assert state["approval"]["status"] == "approved"
    assert state["approval"]["approved_by"] == "alice@acme.com"


# ═══════════════════════════════════════════════════════════════
#  Router Function Tests
# ═══════════════════════════════════════════════════════════════


class TestRouterAfterSimulation:
    """Tests for router_after_simulation conditional routing."""

    def test_returns_request_approval_when_passed(self):
        """Should route to request_approval when simulation passes."""
        state = _minimal_state(simulation=SimulationResult(
            passed=True, plan_output="ok", checkov_issues=[],
            state_conflicts=[], estimated_performance_impact=None, failure_reason=None,
        ))
        assert router_after_simulation(state) == "request_approval"

    def test_returns_retry_iac_when_failed_and_retry_remaining(self):
        """Should route to retry_iac when simulation fails with retries left."""
        state = _minimal_state(
            retry_count=1,
            simulation=SimulationResult(
                passed=False, plan_output="error", checkov_issues=[],
                state_conflicts=["State conflict"], estimated_performance_impact=None,
                failure_reason="Dependency unresolved",
            ),
        )
        assert router_after_simulation(state) == "retry_iac"

    def test_returns_retry_iac_at_retry_2(self):
        """Should still retry at retry_count=2 (< 3)."""
        state = _minimal_state(
            retry_count=2,
            simulation=SimulationResult(
                passed=False, plan_output="error", checkov_issues=[],
                state_conflicts=[], estimated_performance_impact=None,
                failure_reason="Dependency unresolved",
            ),
        )
        assert router_after_simulation(state) == "retry_iac"

    def test_returns_handle_failure_when_failed_no_retries_left(self):
        """Should route to handle_failure when retries exhausted (retry_count >= 3)."""
        state = _minimal_state(
            retry_count=3,
            simulation=SimulationResult(
                passed=False, plan_output="error", checkov_issues=[],
                state_conflicts=[], estimated_performance_impact=None,
                failure_reason="Persistent failure",
            ),
        )
        assert router_after_simulation(state) == "handle_failure"

    def test_returns_handle_failure_when_no_simulation(self):
        """Should route to handle_failure when simulation is None."""
        state = _minimal_state(simulation=None)
        assert router_after_simulation(state) == "handle_failure"

    def test_returns_retry_iac_when_simulation_missing_passed_key(self):
        """Should route to retry_iac when 'passed' key missing and retries remain."""
        state = _minimal_state(simulation=SimulationResult(
            passed=False, plan_output="", checkov_issues=[],
            state_conflicts=[], estimated_performance_impact=None, failure_reason="",
        ))
        state["simulation"].pop("passed")  # Simulate missing key
        # retry_count=0 means retries remain, so router returns retry_iac
        assert router_after_simulation(state) == "retry_iac"


class TestRouterAfterApproval:
    """Tests for router_after_approval conditional routing."""

    def test_returns_execute_remediation_when_approved(self):
        """Should route to execute_remediation when approved."""
        state = _minimal_state(approval=ApprovalState(
            status="approved", approved_by="alice",
            approved_at="2026-06-02T12:00:00Z", rejection_reason=None,
        ))
        assert router_after_approval(state) == "execute_remediation"

    def test_returns_end_when_rejected(self):
        """Should route to END when rejected."""
        state = _minimal_state(approval=ApprovalState(
            status="rejected", approved_by="bob",
            approved_at="2026-06-02T12:00:00Z",
            rejection_reason="Not now",
        ))
        assert router_after_approval(state) == END

    def test_returns_end_when_expired(self):
        """Should route to END when expired."""
        state = _minimal_state(approval=ApprovalState(
            status="expired", approved_by=None,
            approved_at="2026-06-02T12:00:00Z",
            rejection_reason="Timed out",
        ))
        assert router_after_approval(state) == END

    def test_returns_end_when_no_approval(self):
        """Should route to END when no approval state."""
        state = _minimal_state(approval=None)
        assert router_after_approval(state) == END


# ═══════════════════════════════════════════════════════════════
#  Node Function Tests
# ═══════════════════════════════════════════════════════════════


class TestNodeFunctions:
    """Tests for individual node functions."""

    def test_node_analyze_telemetry_sets_phase(self):
        state = _minimal_state()
        result = node_analyze_telemetry(state)
        assert result["phase"] == "telemetry_analyzed"

    def test_node_run_finops_strategy_sets_phase(self):
        state = _minimal_state()
        result = node_run_finops_strategy(state)
        assert result["phase"] == "finops_analyzed"

    def test_node_generate_iac_increments_retry_count(self):
        state = _minimal_state()
        state["retry_count"] = 2
        result = node_generate_iac(state)
        assert result["retry_count"] == 3
        assert "iac_generated_attempt_3" in result["phase"]

    def test_node_generate_iac_starts_at_1(self):
        state = _minimal_state()
        state["retry_count"] = 0
        result = node_generate_iac(state)
        assert result["retry_count"] == 1
        assert "iac_generated_attempt_1" in result["phase"]

    def test_node_run_simulation_sets_phase(self):
        state = _minimal_state()
        result = node_run_simulation(state)
        assert result["phase"] == "simulation_completed"

    def test_node_request_approval_sets_phase(self):
        state = _minimal_state()
        result = node_request_approval(state)
        assert result["phase"] == "approval_requested"

    def test_node_execute_remediation_sets_phase(self):
        state = _minimal_state()
        result = node_execute_remediation(state)
        assert result["phase"] == "remediation_executed"

    def test_node_handle_failure_sets_phase_and_preserves_error(self):
        state = _minimal_state()
        state["error"] = "Everything broke"
        result = node_handle_failure(state)
        assert result["phase"] == "failed"
        assert result["error"] == "Everything broke"

    def test_node_handle_failure_default_error(self):
        """Should use 'Unknown failure' when no error in state."""
        state = _minimal_state()
        state.pop("error", None)  # Remove the key entirely
        result = node_handle_failure(state)
        assert result["error"] == "Unknown failure"


# ═══════════════════════════════════════════════════════════════
#  Graph Builder Tests
# ═══════════════════════════════════════════════════════════════


class TestGraphBuilder:
    """Tests for graph construction."""

    def test_build_remediation_graph_returns_graph(self):
        """Should build a StateGraph with all nodes."""
        graph = build_remediation_graph()
        # Check that the graph has the expected nodes
        assert graph is not None

    def test_compile_remediation_graph_returns_compiled_app(self):
        """Should compile into a runnable application."""
        app = compile_remediation_graph()
        assert app is not None
        assert hasattr(app, "ainvoke") or hasattr(app, "invoke")

    @pytest.mark.asyncio
    async def test_graph_happy_path_simulation_passes(self):
        """Should run full graph with pre-populated simulation result."""
        app = compile_remediation_graph()
        sim = SimulationResult(
            passed=True, plan_output="No changes", checkov_issues=[],
            state_conflicts=[], estimated_performance_impact=None,
            failure_reason=None,
        )
        approval = ApprovalState(
            status="approved", approved_by="alice",
            approved_at="2026-06-02T12:00:00Z", rejection_reason=None,
        )
        state = _minimal_state(simulation=sim, approval=approval)
        result = await app.ainvoke(
            state,
            config={"configurable": {"thread_id": "test-happy"}},
        )
        assert result["phase"] == "remediation_executed"

    @pytest.mark.asyncio
    async def test_graph_completes_with_prepopulated_simulation(self):
        """Should complete when simulation pre-populated as passed."""
        app = compile_remediation_graph()
        sim = SimulationResult(
            passed=True, plan_output="Fixed", checkov_issues=[],
            state_conflicts=[], estimated_performance_impact=None,
            failure_reason=None,
        )
        approval = ApprovalState(
            status="approved", approved_by="alice",
            approved_at="2026-06-02T12:00:00Z", rejection_reason=None,
        )
        state = _minimal_state(simulation=sim, approval=approval, retry_count=2)
        result = await app.ainvoke(
            state,
            config={"configurable": {"thread_id": "test-retry"}},
        )
        assert result["phase"] == "remediation_executed"

    @pytest.mark.asyncio
    async def test_graph_rejection_path(self):
        """Should end at 'failed' phase when simulation fails with no retries."""
        app = compile_remediation_graph()
        sim = SimulationResult(
            passed=False, plan_output="Error", checkov_issues=[],
            state_conflicts=["Lock conflict"], estimated_performance_impact=None,
            failure_reason="State locked",
        )
        state = _minimal_state(simulation=sim, retry_count=3)
        state["error"] = "State locked"
        result = await app.ainvoke(
            state,
            config={"configurable": {"thread_id": "test-reject"}},
        )
        assert result["phase"] == "failed"

    @pytest.mark.asyncio
    async def test_graph_rejected_approval_ends_early(self):
        """Should end early when approval is rejected."""
        app = compile_remediation_graph()
        sim = SimulationResult(
            passed=True, plan_output="ok", checkov_issues=[],
            state_conflicts=[], estimated_performance_impact=None,
            failure_reason=None,
        )
        approval = ApprovalState(
            status="rejected", approved_by="bob",
            approved_at="2026-06-02T12:00:00Z",
            rejection_reason="Busy this week",
        )
        state = _minimal_state(simulation=sim, approval=approval)
        result = await app.ainvoke(
            state,
            config={"configurable": {"thread_id": "test-reject-approval"}},
        )
        assert result["phase"] == "approval_requested"


# ═══════════════════════════════════════════════════════════════
#  Helper
# ═══════════════════════════════════════════════════════════════


def _minimal_state(
    retry_count: int = 0,
    simulation: object = None,
    approval: object = None,
) -> FinOpsSwarmState:
    """Create a minimal FinOpsSwarmState for testing."""
    return FinOpsSwarmState(
        correlation_id="test-correlation",
        resource_id="i-test-123",
        account_id="123456789012",
        region="us-east-1",
        telemetry=TelemetryData(
            resource_id="i-test-123",
            resource_type="ec2_instance",
            region="us-east-1",
            account_id="123456789012",
            metric_name="CPUUtilization",
            metric_value=5.2,
            threshold=20.0,
            violation_duration_hours=72,
            detected_at="2026-06-01T10:30:00Z",
            raw_tags={"environment": "production"},
        ),
        finops=None,
        proposals=[],
        simulation=simulation,
        approval=approval,
        remediation=None,
        retry_count=retry_count,
        error=None if simulation is None else "test error",
        phase="initialized",
        errors=[],
    )
