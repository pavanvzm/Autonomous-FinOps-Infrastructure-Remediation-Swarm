"""
Tests for the Digital Twin Simulator Agent.

Covers:
  - HCL template generation
  - Terraform plan JSON output parsing
  - Checkov JSON output parsing
  - State validation logic
  - Full simulation pipeline (orchestrator with mock subprocesses)
  - Risk flag computation
"""

import json
import os
import tempfile
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from finops_swarm.clients.digital_twin import (
    CHECKOV_TIMEOUT_SECONDS,
    CheckovRunner,
    DigitalTwinSimulator,
    SimulationError,
    StateValidator,
    TerraformPlanRunner,
    TerraformPlanError,
    _generate_hcl_from_proposal,
)
from finops_swarm.models.schemas import (
    ChangeType,
    IaCProposal,
    PlanResourceChange,
    PolicyCheckResult,
    PolicyViolation,
    ResourceChange,
    ResourceChangeSummary,
    ResourceType,
    SimulationResult,
    SimulationStatus,
    StateValidationResult,
)

# ═══════════════════════════════════════════════════════════════
#  Sample Fixtures
# ═══════════════════════════════════════════════════════════════


SAMPLE_TERRAFORM_STATE = {
    "version": 4,
    "serial": 42,
    "lineage": "abc-123-def",
    "terraform_version": "1.5.0",
    "resources": [
        {
            "address": "aws_instance.web[0]",
            "type": "aws_instance",
            "name": "web",
            "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
            "instances": [
                {
                    "index_key": 0,
                    "attributes": {
                        "id": "i-0abc123def456",
                        "instance_type": "m5.xlarge",
                        "ami": "ami-0c55b159cbfafe1f0",
                        "tags": {"Name": "web-server"},
                        "subnet_id": "subnet-abc123",
                    },
                }
            ],
        },
        {
            "address": "aws_ebs_volume.data[0]",
            "type": "aws_ebs_volume",
            "name": "data",
            "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
            "instances": [
                {
                    "index_key": 0,
                    "attributes": {
                        "id": "vol-0abc123",
                        "size": 500,
                        "type": "gp3",
                        "availability_zone": "us-east-1a",
                        "tags": {"Name": "data-volume"},
                    },
                }
            ],
        },
    ],
}

SAMPLE_IAC_PROPOSAL_EC2 = IaCProposal(
    resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123def456",
    resource_type=ResourceType.EC2_INSTANCE,
    terraform_resource_address="aws_instance.web[0]",
    change_type=ChangeType.RESIZE,
    changes=[
        ResourceChange(
            field="instance_type",
            old_value="m5.xlarge",
            new_value="m5.large",
            change_category="modification",
        )
    ],
    current_config={"instance_type": "m5.xlarge"},
    target_config={"instance_type": "m5.large"},
    hcl_diff='resource "aws_instance.web[0]" {\n  instance_type: "m5.xlarge" → "m5.large"\n}',
    estimated_monthly_savings=70.08,
    requires_recreation=False,
    risk_factors=[],
)

SAMPLE_IAC_PROPOSAL_EBS = IaCProposal(
    resource_id="arn:aws:ec2:us-east-1:123456789012:volume/vol-0abc123",
    resource_type=ResourceType.EBS_VOLUME,
    terraform_resource_address="aws_ebs_volume.data[0]",
    change_type=ChangeType.MODIFY,
    changes=[
        ResourceChange(
            field="size",
            old_value=500,
            new_value=100,
            change_category="modification",
        ),
        ResourceChange(
            field="type",
            old_value="io2",
            new_value="gp3",
            change_category="modification",
        ),
    ],
    current_config={"size": 500, "type": "io2"},
    target_config={"size": 100, "type": "gp3"},
    hcl_diff='resource "aws_ebs_volume.data[0]" {\n  size: "500" → "100"\n  type: "io2" → "gp3"\n}',
    estimated_monthly_savings=55.00,
    requires_recreation=False,
    risk_factors=[],
)

SAMPLE_CHECKOV_OUTPUT = json.dumps({
    "results": {
        "passed_checks": [
            {
                "check_id": "CKV_AWS_1",
                "check_name": "Ensure IAM password policy requires at least one uppercase letter",
                "file_path": "/main.tf",
                "resource": "aws_instance.web[0]",
                "severity": "MEDIUM",
                "guideline": "https://docs.bridgecrew.io/docs/iam_1",
                "check_result": {"result": "PASSED"},
            }
        ],
        "failed_checks": [
            {
                "check_id": "CKV_AWS_2",
                "check_name": "Ensure instance doesn't have public IP",
                "file_path": "/main.tf",
                "resource": "aws_instance.web[0]",
                "severity": "HIGH",
                "guideline": "https://docs.bridgecrew.io/docs/networking_1",
                "check_result": {"result": "FAILED"},
            }
        ],
        "skipped_checks": [],
    },
    "summary": {"passed": 1, "failed": 1, "skipped": 0},
})

SAMPLE_CHECKOV_OUTPUT_EMPTY = json.dumps({
    "results": {"passed_checks": [], "failed_checks": [], "skipped_checks": []},
    "summary": {"passed": 0, "failed": 0, "skipped": 0},
})

SAMPLE_PLAN_OUTPUT_WITH_CHANGES = """\
{"@level":"info","@message":"Terraform 1.5.0","@timestamp":"2024-01-01T00:00:00Z"}
{"@level":"info","@message":"Plan: 1 to add, 2 to change, 1 to destroy.","@timestamp":"2024-01-01T00:00:00Z"}
{"@level":"info","@message":"Changes to Outputs:","@timestamp":"2024-01-01T00:00:00Z","changes":{"add":1,"change":2,"destroy":1,"operation":"plan"}}
"""

SAMPLE_PLAN_OUTPUT_NO_CHANGES = """\
{"@level":"info","@message":"Terraform 1.5.0","@timestamp":"2024-01-01T00:00:00Z"}
{"@level":"info","@message":"No changes. Infrastructure is up-to-date.","@timestamp":"2024-01-01T00:00:00Z"}
{"@level":"info","@message":"Changes to Outputs:","@timestamp":"2024-01-01T00:00:00Z","changes":{"add":0,"change":0,"destroy":0,"operation":"plan"}}
"""


# ═══════════════════════════════════════════════════════════════
#  Tests: HCL Generation
# ═══════════════════════════════════════════════════════════════


class TestHCLGeneration:
    def test_generates_ec2_resource_block(self):
        """Should generate a valid aws_instance resource block."""
        hcl = _generate_hcl_from_proposal(SAMPLE_IAC_PROPOSAL_EC2)
        assert 'resource "aws_instance" "web"' in hcl
        assert 'instance_type = "m5.large"' in hcl
        assert "# Auto-generated by FinOps Swarm" in hcl

    def test_generates_ebs_resource_block(self):
        """Should generate a valid aws_ebs_volume resource block."""
        hcl = _generate_hcl_from_proposal(SAMPLE_IAC_PROPOSAL_EBS)
        assert 'resource "aws_ebs_volume" "data"' in hcl
        assert "size = 100" in hcl
        assert 'type = "gp3"' in hcl

    def test_includes_proposal_id_in_comment(self):
        """Should include the proposal ID in a comment."""
        hcl = _generate_hcl_from_proposal(SAMPLE_IAC_PROPOSAL_EC2)
        assert SAMPLE_IAC_PROPOSAL_EC2.proposal_id in hcl

    def test_handles_empty_target_config(self):
        """Should handle proposals with empty target config gracefully."""
        from pydantic import Field

        proposal = IaCProposal(
            resource_id="arn:aws:ec2:us-east-1:123:instance/i-1",
            resource_type=ResourceType.EC2_INSTANCE,
            terraform_resource_address="aws_instance.test",
            change_type=ChangeType.RESIZE,
            changes=[
                ResourceChange(
                    field="instance_type", old_value="t3.large", new_value="t3.medium"
                )
            ],
            current_config={},
            target_config={"instance_type": "t3.medium"},
        )
        hcl = _generate_hcl_from_proposal(proposal)
        assert 'instance_type = "t3.medium"' in hcl


# ═══════════════════════════════════════════════════════════════
#  Tests: Terraform Plan Runner
# ═══════════════════════════════════════════════════════════════


class TestTerraformPlanRunner:
    def setup_method(self):
        self.runner = TerraformPlanRunner(mode="local")

    def test_parse_plan_output_with_changes(self):
        """Should parse plan output and extract change counts."""
        summary, changes = self.runner._parse_plan_output(
            SAMPLE_PLAN_OUTPUT_WITH_CHANGES
        )
        assert summary.add == 1
        assert summary.change == 2
        assert summary.destroy == 1

    def test_parse_plan_output_no_changes(self):
        """Should parse plan output when no changes exist."""
        summary, changes = self.runner._parse_plan_output(
            SAMPLE_PLAN_OUTPUT_NO_CHANGES
        )
        assert summary.add == 0
        assert summary.change == 0
        assert summary.destroy == 0

    def test_parse_summary_line(self):
        """Should correctly parse 'X to add, Y to change, Z to destroy' strings."""
        result = TerraformPlanRunner._parse_summary_line("1 to add, 2 to change, 1 to destroy")
        assert result.add == 1
        assert result.change == 2
        assert result.destroy == 1

    def test_parse_summary_line_zero_values(self):
        """Should handle zero values correctly."""
        result = TerraformPlanRunner._parse_summary_line("0 to add, 0 to change, 0 to destroy")
        assert result.add == 0
        assert result.change == 0
        assert result.destroy == 0

    def test_parse_summary_line_reorder(self):
        """Should handle different orderings."""
        result = TerraformPlanRunner._parse_summary_line("0 to destroy, 3 to add, 1 to change")
        assert result.add == 3
        assert result.change == 1
        assert result.destroy == 0

    def test_extract_number(self):
        """Should extract first number from text."""
        assert TerraformPlanRunner._extract_number("3 to add") == 3
        assert TerraformPlanRunner._extract_number("0 to destroy") == 0
        assert TerraformPlanRunner._extract_number("no numbers") == 0

    def test_parse_resource_changes(self):
        """Should parse resource_changes from plan output."""
        output = (
            SAMPLE_PLAN_OUTPUT_NO_CHANGES.strip()
            + '\n{"resource_changes":[{"address":"aws_instance.web[0]",'
            + '"change":{"actions":["update"],"before":{"instance_type":"m5.xlarge"},'
            + '"after":{"instance_type":"m5.large"}}}]}\n'
        )
        summary, changes = self.runner._parse_plan_output(output)
        assert len(changes) == 1
        assert changes[0].address == "aws_instance.web[0]"
        assert changes[0].actions == ["update"]
        assert changes[0].before == {"instance_type": "m5.xlarge"}

    def test_invalid_mode_raises(self):
        """Should raise ValueError for unsupported mode."""
        with pytest.raises(ValueError, match="Unsupported mode"):
            TerraformPlanRunner(mode="invalid")

    @pytest.mark.asyncio
    async def test_terraform_not_found(self):
        """Should raise TerraformPlanError when terraform binary is missing."""
        runner = TerraformPlanRunner(mode="local", terraform_binary="terraform-nonexistent")
        with tempfile.TemporaryDirectory() as tmpdir:
            with pytest.raises(TerraformPlanError, match="not found"):
                await runner.init_and_plan(tmpdir)


# ═══════════════════════════════════════════════════════════════
#  Tests: Checkov Runner
# ═══════════════════════════════════════════════════════════════


class TestCheckovRunner:
    def setup_method(self):
        self.runner = CheckovRunner()

    def test_parse_output_with_violations(self):
        """Should parse Checkov JSON output with passed and failed checks."""
        violations = self.runner._parse_output(SAMPLE_CHECKOV_OUTPUT)
        assert len(violations) == 2

        passed = [v for v in violations if v.status == PolicyCheckResult.PASSED]
        failed = [v for v in violations if v.status == PolicyCheckResult.FAILED]
        assert len(passed) == 1
        assert len(failed) == 1

        assert failed[0].check_id == "CKV_AWS_2"
        assert failed[0].severity == "HIGH"

    def test_parse_output_empty(self):
        """Should return empty list for empty Checkov results."""
        violations = self.runner._parse_output(SAMPLE_CHECKOV_OUTPUT_EMPTY)
        assert len(violations) == 0

    def test_parse_output_invalid_json(self):
        """Should return empty list for invalid JSON."""
        violations = self.runner._parse_output("not json")
        assert len(violations) == 0

    def test_parse_output_with_skipped(self):
        """Should parse skipped checks."""
        data = json.loads(SAMPLE_CHECKOV_OUTPUT)
        data["results"]["skipped_checks"] = [
            {
                "check_id": "CKV_AWS_3",
                "check_name": "Ensure ...",
                "file_path": "/main.tf",
                "resource": "aws_instance.web[0]",
                "severity": "LOW",
                "check_result": {"result": "SKIPPED"},
            }
        ]
        violations = self.runner._parse_output(json.dumps(data))
        skipped = [v for v in violations if v.status == PolicyCheckResult.SKIPPED]
        assert len(skipped) == 1
        assert skipped[0].check_id == "CKV_AWS_3"

    def test_parse_output_alternate_format(self):
        """Should handle alternative 'results' as a list format."""
        alt_output = json.dumps({
            "results": [
                {
                    "check_id": "CKV_AWS_4",
                    "check_name": "Some check",
                    "file_path": "/main.tf",
                    "resource": "aws_instance.web[0]",
                    "check_result": {"result": "FAILED"},
                }
            ]
        })
        violations = self.runner._parse_output(alt_output)
        assert len(violations) == 1
        assert violations[0].check_id == "CKV_AWS_4"

    @pytest.mark.asyncio
    async def test_checkov_not_found_returns_empty(self):
        """Should return empty list when Checkov binary is missing."""
        runner = CheckovRunner(checkov_binary="checkov-nonexistent")
        with tempfile.TemporaryDirectory() as tmpdir:
            violations = await runner.run(tmpdir)
            assert violations == []


# ═══════════════════════════════════════════════════════════════
#  Tests: State Validator
# ═══════════════════════════════════════════════════════════════


class TestStateValidator:
    def setup_method(self):
        self.validator = StateValidator()

    def test_valid_state(self):
        """Should pass validation for valid state transition."""
        before = {
            "version": 4,
            "serial": 42,
            "terraform_version": "1.5.0",
            "resources": [],
        }
        after = {
            "version": 4,
            "serial": 43,
            "terraform_version": "1.5.0",
            "resources": [],
        }
        result = self.validator.validate(before, after)
        assert result.is_valid
        assert len(result.issues) == 0

    def test_serial_mismatch_decreasing(self):
        """Should flag when serial number decreases."""
        before = {"serial": 50, "terraform_version": "1.5.0", "resources": []}
        after = {"serial": 40, "terraform_version": "1.5.0", "resources": []}
        result = self.validator.validate(before, after)
        assert not result.is_valid
        assert not result.serial_match

    def test_serial_equal_is_valid(self):
        """Should allow equal serial for simulation (plan-only)."""
        before = {"serial": 42, "terraform_version": "1.5.0", "resources": []}
        after = {"serial": 42, "terraform_version": "1.5.0", "resources": []}
        result = self.validator.validate(before, after)
        assert result.serial_match

    def test_version_incompatible(self):
        """Should flag when TF version is too old."""
        before = {"version": 4, "serial": 1, "terraform_version": "0.12.0", "resources": []}
        after = {"version": 4, "serial": 1, "terraform_version": "0.12.0", "resources": []}
        result = self.validator.validate(before, after)
        assert not result.version_compatible
        assert not result.is_valid

    def test_missing_resources_key(self):
        """Should flag when resources key is missing."""
        before = {"serial": 1, "terraform_version": "1.5.0"}
        after = {"serial": 1, "terraform_version": "1.5.0", "resources": []}
        result = self.validator.validate(before, after)
        assert not result.is_valid
        assert any("missing 'resources' key" in i for i in result.issues)

    def test_version_compatibility_checks(self):
        """Test the version compatibility helper method."""
        assert self.validator._check_version_compatibility({"terraform_version": "1.3.0"})
        assert self.validator._check_version_compatibility({"terraform_version": "1.5.6"})
        assert not self.validator._check_version_compatibility({"terraform_version": "1.2.0"})
        assert not self.validator._check_version_compatibility({"terraform_version": "0.15.0"})
        assert not self.validator._check_version_compatibility({"terraform_version": "0.12.0"})
        # Edge cases
        assert not self.validator._check_version_compatibility({})
        assert not self.validator._check_version_compatibility({"terraform_version": "latest"})

    def test_provider_consistency(self):
        """Should flag when providers differ between states."""
        before = {
            "serial": 1,
            "terraform_version": "1.5.0",
            "resources": [
                {
                    "address": "aws_instance.web",
                    "type": "aws_instance",
                    "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
                }
            ],
        }
        after = {
            "serial": 1,
            "terraform_version": "1.5.0",
            "resources": [
                {
                    "address": "aws_ebs_volume.data",
                    "type": "aws_ebs_volume",
                    "provider": "provider[\"registry.terraform.io/hashicorp/null\"]",
                }
            ],
        }
        result = self.validator.validate(before, after)
        assert not result.is_valid
        assert any("Provider mismatch" in i for i in result.issues)


# ═══════════════════════════════════════════════════════════════
#  Tests: Risk Flag Computation
# ═══════════════════════════════════════════════════════════════


class TestRiskFlags:
    def test_destroy_operations_flag(self):
        """Should flag when plan includes destructions."""
        flags = DigitalTwinSimulator._compute_risk_flags(
            SimulationStatus.PASSED,
            [],
            StateValidationResult(is_valid=True),
            ResourceChangeSummary(destroy=2),
        )
        assert any("destruction" in f.lower() or "destroy" in f.lower() for f in flags)

    def test_high_severity_policy_flags(self):
        """Should flag high-severity policy violations."""
        violations = [
            PolicyViolation(
                check_id="CKV_AWS_2",
                check_name="Public IP test",
                severity="HIGH",
                status=PolicyCheckResult.FAILED,
            )
        ]
        flags = DigitalTwinSimulator._compute_risk_flags(
            SimulationStatus.PASSED,
            violations,
            StateValidationResult(is_valid=True),
            ResourceChangeSummary(),
        )
        assert any("high/critical" in f.lower() for f in flags)

    def test_state_validation_failure_flags(self):
        """Should flag state validation failures."""
        flags = DigitalTwinSimulator._compute_risk_flags(
            SimulationStatus.PASSED,
            [],
            StateValidationResult(
                is_valid=False,
                issues=["Serial mismatch"],
                serial_match=False,
            ),
            ResourceChangeSummary(),
        )
        assert any("state validation" in f.lower() for f in flags)
        assert any("serial" in f.lower() for f in flags)

    def test_no_risk_flags_on_clean(self):
        """Should return no flags for a clean simulation."""
        flags = DigitalTwinSimulator._compute_risk_flags(
            SimulationStatus.PASSED,
            [],
            StateValidationResult(is_valid=True),
            ResourceChangeSummary(),
        )
        assert len(flags) == 0


# ═══════════════════════════════════════════════════════════════
#  Tests: Simulated After State Building
# ═══════════════════════════════════════════════════════════════


class TestSimulatedAfterState:
    def test_applies_instance_type_change(self):
        """Should apply instance_type change to simulated after state."""
        simulator = DigitalTwinSimulator(mode="local")
        after_state = simulator._build_simulated_after_state(
            SAMPLE_TERRAFORM_STATE, SAMPLE_IAC_PROPOSAL_EC2
        )

        # Find the instance resource
        for res in after_state.get("resources", []):
            if res.get("address") == "aws_instance.web[0]":
                for inst in res.get("instances", []):
                    attrs = inst.get("attributes", {})
                    assert attrs["instance_type"] == "m5.large"

    def test_bumps_serial(self):
        """Should increment serial in simulated after state."""
        simulator = DigitalTwinSimulator(mode="local")
        after_state = simulator._build_simulated_after_state(
            SAMPLE_TERRAFORM_STATE, SAMPLE_IAC_PROPOSAL_EC2
        )
        assert after_state["serial"] == 43  # 42 + 1

    def test_applies_ebs_changes(self):
        """Should apply EBS size and type changes."""
        simulator = DigitalTwinSimulator(mode="local")
        after_state = simulator._build_simulated_after_state(
            SAMPLE_TERRAFORM_STATE, SAMPLE_IAC_PROPOSAL_EBS
        )
        for res in after_state.get("resources", []):
            if res.get("address") == "aws_ebs_volume.data[0]":
                for inst in res.get("instances", []):
                    attrs = inst.get("attributes", {})
                    assert attrs["size"] == 100
                    assert attrs["type"] == "gp3"


# ═══════════════════════════════════════════════════════════════
#  Tests: SimulationResult Properties
# ═══════════════════════════════════════════════════════════════


class TestSimulationResultApproval:
    def test_approved_when_all_gates_pass(self):
        """Should return can_proceed=True when all gates pass."""
        result = SimulationResult(
            proposal_id="test-1",
            status=SimulationStatus.PASSED,
            plan_summary=ResourceChangeSummary(add=1),
            state_validation=StateValidationResult(is_valid=True),
        )
        assert result.is_approved_for_apply

    def test_not_approved_when_failed(self):
        """Should return can_proceed=False when simulation failed."""
        result = SimulationResult(
            proposal_id="test-1",
            status=SimulationStatus.FAILED,
        )
        assert not result.is_approved_for_apply

    def test_not_approved_when_errored(self):
        """Should return can_proceed=False when simulation errored."""
        result = SimulationResult(
            proposal_id="test-1",
            status=SimulationStatus.ERROR,
            error_message="Something broke",
        )
        assert not result.is_approved_for_apply

    def test_not_approved_with_critical_violations(self):
        """Should return can_proceed=False with HIGH/CRITICAL violations."""
        result = SimulationResult(
            proposal_id="test-1",
            status=SimulationStatus.PASSED,
            policy_violations=[
                PolicyViolation(
                    check_id="CKV_AWS_2",
                    check_name="Public IP",
                    severity="CRITICAL",
                    status=PolicyCheckResult.FAILED,
                )
            ],
            state_validation=StateValidationResult(is_valid=True),
        )
        assert not result.is_approved_for_apply

    def test_allows_low_severity_violations(self):
        """Should allow proceed with LOW severity violations."""
        result = SimulationResult(
            proposal_id="test-1",
            status=SimulationStatus.PASSED,
            policy_violations=[
                PolicyViolation(
                    check_id="CKV_AWS_99",
                    check_name="Minor check",
                    severity="LOW",
                    status=PolicyCheckResult.FAILED,
                )
            ],
            state_validation=StateValidationResult(is_valid=True),
        )
        assert result.is_approved_for_apply


# ═══════════════════════════════════════════════════════════════
#  Tests: Full Orchestration (Mocked Subprocesses)
# ═══════════════════════════════════════════════════════════════


class TestDigitalTwinSimulator:
    @pytest.mark.asyncio
    async def test_simulate_returns_simulation_result(self):
        """Should return a SimulationResult with proper structure."""
        simulator = DigitalTwinSimulator(mode="local")

        # Mock subprocess calls to avoid needing terraform/checkov
        with patch.object(
            simulator.plan_runner, "init_and_plan",
            new=AsyncMock(return_value=(
                ResourceChangeSummary(add=1, change=0, destroy=0),
                [
                    PlanResourceChange(
                        address="aws_instance.web[0]",
                        actions=["update"],
                        change_summary="update",
                        before={"instance_type": "m5.xlarge"},
                        after={"instance_type": "m5.large"},
                    )
                ],
                "Mock plan output",
            )),
        ), patch.object(
            simulator.checkov_runner, "run",
            new=AsyncMock(return_value=[]),
        ):
            result = await simulator.simulate(
                proposal=SAMPLE_IAC_PROPOSAL_EC2,
                terraform_state=SAMPLE_TERRAFORM_STATE,
            )

        assert isinstance(result, SimulationResult)
        assert result.proposal_id == SAMPLE_IAC_PROPOSAL_EC2.proposal_id
        assert result.simulation_id is not None
        assert result.plan_summary.add == 1
        assert result.status == SimulationStatus.PASSED
        assert result.duration_seconds >= 0

    @pytest.mark.asyncio
    async def test_simulate_with_policy_violations(self):
        """Should include policy violations in result."""
        simulator = DigitalTwinSimulator(mode="local")

        mock_violations = [
            PolicyViolation(
                check_id="CKV_AWS_2",
                check_name="Public IP test",
                severity="HIGH",
                status=PolicyCheckResult.FAILED,
            )
        ]

        with patch.object(
            simulator.plan_runner, "init_and_plan",
            new=AsyncMock(return_value=(
                ResourceChangeSummary(add=1),
                [PlanResourceChange(
                    address="aws_instance.web[0]",
                    actions=["update"],
                    change_summary="update",
                )],
                "mock",
            )),
        ), patch.object(
            simulator.checkov_runner, "run",
            new=AsyncMock(return_value=mock_violations),
        ):
            result = await simulator.simulate(
                proposal=SAMPLE_IAC_PROPOSAL_EC2,
                terraform_state=SAMPLE_TERRAFORM_STATE,
            )

        assert len(result.policy_violations) == 1
        assert result.policy_violations[0].check_id == "CKV_AWS_2"
        assert len(result.risk_flags) > 0

    @pytest.mark.asyncio
    async def test_simulate_plan_failure(self):
        """Should handle terraform plan failures gracefully."""
        simulator = DigitalTwinSimulator(mode="local")

        with patch.object(
            simulator.plan_runner, "init_and_plan",
            new=AsyncMock(side_effect=TerraformPlanError("Plan failed!")),
        ), patch.object(
            simulator.checkov_runner, "run",
            new=AsyncMock(return_value=[]),
        ):
            result = await simulator.simulate(
                proposal=SAMPLE_IAC_PROPOSAL_EC2,
                terraform_state=SAMPLE_TERRAFORM_STATE,
            )

        assert result.status == SimulationStatus.FAILED
        assert "Plan failed!" in (result.error_message or "")

    @pytest.mark.asyncio
    async def test_simulate_cleans_up_temp_dir(self):
        """Should clean up temporary directory after simulation."""
        simulator = DigitalTwinSimulator(mode="local")

        temp_dir_used = []

        original_mkdtemp = tempfile.mkdtemp

        def tracking_mkdtemp(**kwargs):
            d = original_mkdtemp(**kwargs)
            temp_dir_used.append(d)
            return d

        with patch.object(
            simulator.plan_runner, "init_and_plan",
            new=AsyncMock(return_value=(
                ResourceChangeSummary(),
                [],
                "mock",
            )),
        ), patch.object(
            simulator.checkov_runner, "run",
            new=AsyncMock(return_value=[]),
        ), patch(
            "finops_swarm.clients.digital_twin.tempfile.mkdtemp",
            side_effect=tracking_mkdtemp,
        ):
            result = await simulator.simulate(
                proposal=SAMPLE_IAC_PROPOSAL_EC2,
                terraform_state=SAMPLE_TERRAFORM_STATE,
            )

        # Temp dir should be cleaned up
        if temp_dir_used:
            assert not os.path.exists(temp_dir_used[0])

    @pytest.mark.asyncio
    async def test_simulate_detects_recreation(self):
        """Should detect when resources require recreation."""
        simulator = DigitalTwinSimulator(mode="local")

        with patch.object(
            simulator.plan_runner, "init_and_plan",
            new=AsyncMock(return_value=(
                ResourceChangeSummary(add=1, change=0, destroy=1),
                [
                    PlanResourceChange(
                        address="aws_instance.web[0]",
                        actions=["create", "delete"],
                        change_summary="create, delete",
                    )
                ],
                "mock",
            )),
        ), patch.object(
            simulator.checkov_runner, "run",
            new=AsyncMock(return_value=[]),
        ):
            result = await simulator.simulate(
                proposal=SAMPLE_IAC_PROPOSAL_EC2,
                terraform_state=SAMPLE_TERRAFORM_STATE,
            )

        assert result.requires_recreation
        assert any("destruction" in f.lower() for f in result.risk_flags)
