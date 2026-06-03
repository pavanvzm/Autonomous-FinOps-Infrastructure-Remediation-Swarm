"""
Tests for the IaC Refactoring Agent.

Uses mock Terraform state fixtures to test proposal generation
for EC2 instance type changes and EBS volume modifications.
"""

import json
import pytest

from finops_swarm.clients.iac_refactorer import (
    generate_ec2_downsize_proposal,
    generate_ebs_modify_proposal,
    generate_proposals,
    suggest_downsize,
    estimate_ec2_savings,
    estimate_ebs_savings,
    find_resource_in_state,
    find_resources_by_type,
)
from finops_swarm.models.schemas import (
    ChangeType,
    IaCProposal,
    ResourceType,
)


# ═══════════════════════════════════════════════════════════════
#  Mock Terraform State Fixtures
# ═══════════════════════════════════════════════════════════════


MOCK_EC2_STATE = {
    "version": 4,
    "terraform_version": "1.9.0",
    "serial": 42,
    "lineage": "abc-def-ghi",
    "resources": [
        {
            "address": "aws_instance.web",
            "mode": "managed",
            "type": "aws_instance",
            "name": "web",
            "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
            "instances": [
                {
                    "index_key": 0,
                    "status": "tainted",
                    "schema_version": 1,
                    "attributes": {
                        "id": "i-0abc123def456",
                        "instance_type": "m5.xlarge",
                        "ami": "ami-0abcdef1234567890",
                        "subnet_id": "subnet-abc123",
                        "vpc_security_group_ids": ["sg-abc123"],
                        "tags": {
                            "Name": "web-server-01",
                            "environment": "staging",
                            "aws:autoscaling:groupName": "web-asg-01",
                        },
                        "root_block_device": [
                            {"volume_size": 100, "volume_type": "gp3"}
                        ],
                    },
                    "dependencies": [
                        "aws_security_group.web_sg",
                        "aws_subnet.web_subnet",
                    ],
                }
            ],
        },
        {
            "address": "aws_instance.worker",
            "mode": "managed",
            "type": "aws_instance",
            "name": "worker",
            "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
            "instances": [
                {
                    "index_key": None,
                    "status": "tainted",
                    "schema_version": 1,
                    "attributes": {
                        "id": "i-0def456abc789",
                        "instance_type": "t3.nano",
                        "ami": "ami-0abcdef1234567890",
                        "subnet_id": "subnet-def456",
                        "tags": {"Name": "worker-01", "environment": "dev"},
                    },
                    "dependencies": [],
                }
            ],
        },
    ],
}


MOCK_EBS_STATE = {
    "version": 4,
    "terraform_version": "1.9.0",
    "serial": 7,
    "lineage": "xyz-789-abc",
    "resources": [
        {
            "address": "aws_ebs_volume.data",
            "mode": "managed",
            "type": "aws_ebs_volume",
            "name": "data",
            "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
            "instances": [
                {
                    "index_key": 0,
                    "status": "tainted",
                    "schema_version": 0,
                    "attributes": {
                        "id": "vol-0abc123def456",
                        "size": 500,
                        "type": "io2",
                        "iops": 3000,
                        "availability_zone": "us-east-1a",
                        "tags": {"Name": "data-volume-01", "environment": "staging"},
                        "encrypted": True,
                    },
                    "dependencies": [],
                }
            ],
        },
        {
            "address": "aws_ebs_volume.logs",
            "mode": "managed",
            "type": "aws_ebs_volume",
            "name": "logs",
            "provider": "provider[\"registry.terraform.io/hashicorp/aws\"]",
            "instances": [
                {
                    "index_key": None,
                    "status": "tainted",
                    "schema_version": 0,
                    "attributes": {
                        "id": "vol-0def456abc789",
                        "size": 100,
                        "type": "gp3",
                        "availability_zone": "us-east-1b",
                        "tags": {"Name": "logs-volume", "environment": "dev"},
                    },
                    "dependencies": [],
                }
            ],
        },
    ],
}


# ═══════════════════════════════════════════════════════════════
#  Tests: Instance Type Suggestion
# ═══════════════════════════════════════════════════════════════


class TestSuggestDownsize:
    """Tests for the instance type suggestion logic."""

    def test_downsize_one_step(self):
        """Should suggest one tier down within the same family."""
        result = suggest_downsize("m5.xlarge", steps=1)
        assert result == "m5.large"

    def test_downsize_two_steps(self):
        """Should suggest two tiers down."""
        result = suggest_downsize("m5.4xlarge", steps=2)
        assert result == "m5.xlarge"

    def test_already_smallest(self):
        """Should return None when already at smallest tier."""
        result = suggest_downsize("t3.nano", steps=1)
        assert result is None

    def test_unknown_family(self):
        """Should return None for unknown instance families."""
        result = suggest_downsize("unknown.type", steps=1)
        assert result is None

    def test_cross_family_not_supported(self):
        """Should not suggest cross-family changes."""
        # t3 and m5 are different families — suggestion stays within family
        result = suggest_downsize("m5.xlarge", steps=1)
        assert "m5" in result  # Stays in m5 family


# ═══════════════════════════════════════════════════════════════
#  Tests: Cost Estimation
# ═══════════════════════════════════════════════════════════════


class TestCostEstimation:
    """Tests for cost estimation functions."""

    def test_ec2_savings_positive(self):
        """Should compute positive savings when downsizing."""
        savings = estimate_ec2_savings("m5.xlarge", "m5.large")
        # m5.xlarge: 0.192/hr, m5.large: 0.096/hr. Diff: 0.096/hr
        # Monthly: 0.096 * 730 = 70.08
        assert savings == 70.08

    def test_ec2_savings_zero_for_same(self):
        """Should return 0 when no change."""
        savings = estimate_ec2_savings("m5.xlarge", "m5.xlarge")
        assert savings == 0.0

    def test_ec2_savings_large_drop(self):
        """Should compute large savings for significant downsizes."""
        savings = estimate_ec2_savings("r5.4xlarge", "r5.large")
        # r5.4xlarge: 1.008/hr, r5.large: 0.126/hr. Diff: 0.882/hr
        # Monthly: 0.882 * 730 = 643.86
        assert savings == 643.86

    def test_ebs_savings_smaller_size(self):
        """Should compute EBS savings from size reduction."""
        savings = estimate_ebs_savings(500, 100, "gp3")
        # (500 - 100) * 0.08 = 32.0
        assert savings == 32.0

    def test_ebs_savings_negative_clamped(self):
        """Should return 0 if 'savings' would be negative."""
        savings = estimate_ebs_savings(100, 200, "gp3")
        assert savings == 0.0


# ═══════════════════════════════════════════════════════════════
#  Tests: State Parsing
# ═══════════════════════════════════════════════════════════════


class TestFindResourceInState:
    """Tests for finding resources in Terraform state."""

    def test_finds_ec2_instance(self):
        """Should find an EC2 instance by address."""
        result = find_resource_in_state(MOCK_EC2_STATE, "aws_instance.web[0]")
        assert result is not None
        assert result["attributes"]["instance_type"] == "m5.xlarge"

    def test_returns_none_for_missing_resource(self):
        """Should return None for non-existent resources."""
        result = find_resource_in_state(MOCK_EC2_STATE, "aws_instance.nonexistent")
        assert result is None

    def test_finds_ebs_volume(self):
        """Should find an EBS volume by address."""
        result = find_resource_in_state(MOCK_EBS_STATE, "aws_ebs_volume.data[0]")
        assert result is not None
        assert result["attributes"]["size"] == 500


class TestFindResourcesByType:
    """Tests for finding all resources of a given type."""

    def test_finds_all_ec2(self):
        """Should find all EC2 instances in state."""
        results = find_resources_by_type(MOCK_EC2_STATE, "aws_instance")
        assert len(results) == 2

    def test_finds_all_ebs(self):
        """Should find all EBS volumes in state."""
        results = find_resources_by_type(MOCK_EBS_STATE, "aws_ebs_volume")
        assert len(results) == 2

    def test_returns_empty_for_unknown_type(self):
        """Should return empty list for unknown types."""
        results = find_resources_by_type(MOCK_EC2_STATE, "aws_nonexistent")
        assert results == []


# ═══════════════════════════════════════════════════════════════
#  Tests: EC2 Downsize Proposal
# ═══════════════════════════════════════════════════════════════


class TestGenerateEc2DownsizeProposal:
    """Tests for EC2 downsize proposal generation."""

    def test_generates_proposal_with_auto_target(self):
        """Should auto-suggest one step down and generate a valid proposal."""
        proposal = generate_ec2_downsize_proposal(
            resource_address="aws_instance.web[0]",
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123def456",
            state=MOCK_EC2_STATE,
        )

        assert proposal is not None
        assert isinstance(proposal, IaCProposal)
        assert proposal.resource_type == ResourceType.EC2_INSTANCE
        assert proposal.change_type == ChangeType.RESIZE
        assert proposal.terraform_resource_address == "aws_instance.web[0]"

        # Should downsize from m5.xlarge to m5.large
        assert proposal.changes[0].field == "instance_type"
        assert proposal.changes[0].old_value == "m5.xlarge"
        assert proposal.changes[0].new_value == "m5.large"

        # Verify target config reflects the change
        assert proposal.target_config["instance_type"] == "m5.large"
        assert proposal.current_config["instance_type"] == "m5.xlarge"

    def test_generates_proposal_with_explicit_target(self):
        """Should use an explicitly provided target type."""
        proposal = generate_ec2_downsize_proposal(
            resource_address="aws_instance.web[0]",
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123def456",
            state=MOCK_EC2_STATE,
            target_type="m5.large",
        )

        assert proposal is not None
        assert proposal.changes[0].new_value == "m5.large"

    def test_returns_none_if_already_smallest(self):
        """Should return None if already at the smallest tier."""
        proposal = generate_ec2_downsize_proposal(
            resource_address="aws_instance.worker",
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0def456abc789",
            state=MOCK_EC2_STATE,
        )

        assert proposal is None  # t3.nano is already the smallest

    def test_includes_risk_factor_for_asg(self):
        """Should flag ASG membership as a risk factor."""
        proposal = generate_ec2_downsize_proposal(
            resource_address="aws_instance.web[0]",
            resource_id="arn:aws:ec2:...",
            state=MOCK_EC2_STATE,
        )

        assert proposal is not None
        assert any("Auto Scaling Group" in rf for rf in proposal.risk_factors)

    def test_generates_hcl_diff(self):
        """Should generate a readable HCL diff string."""
        proposal = generate_ec2_downsize_proposal(
            resource_address="aws_instance.web[0]",
            resource_id="arn:aws:ec2:...",
            state=MOCK_EC2_STATE,
        )

        assert proposal is not None
        assert "m5.xlarge" in proposal.hcl_diff
        assert "m5.large" in proposal.hcl_diff
        assert "aws_instance.web[0]" in proposal.hcl_diff

    def test_returns_none_for_missing_resource(self):
        """Should return None if resource not in state."""
        proposal = generate_ec2_downsize_proposal(
            resource_address="aws_instance.missing",
            resource_id="arn:aws:ec2:...",
            state=MOCK_EC2_STATE,
        )
        assert proposal is None


# ═══════════════════════════════════════════════════════════════
#  Tests: EBS Modify Proposal
# ═══════════════════════════════════════════════════════════════


class TestGenerateEbsModifyProposal:
    """Tests for EBS volume modification proposal generation."""

    def test_reduces_size(self):
        """Should generate a proposal to reduce EBS volume size."""
        proposal = generate_ebs_modify_proposal(
            resource_address="aws_ebs_volume.data[0]",
            resource_id="arn:aws:ec2:us-east-1:123456789012:volume/vol-0abc123def456",
            state=MOCK_EBS_STATE,
            target_size_gb=100,
        )

        assert proposal is not None
        assert proposal.resource_type == ResourceType.EBS_VOLUME
        assert proposal.change_type == ChangeType.MODIFY
        assert proposal.changes[0].field == "size"
        assert proposal.changes[0].old_value == 500
        assert proposal.changes[0].new_value == 100
        assert proposal.estimated_monthly_savings == 50.0  # (500-100)*0.125 (io2 pricing)

    def test_changes_volume_type(self):
        """Should generate a proposal to change EBS volume type."""
        proposal = generate_ebs_modify_proposal(
            resource_address="aws_ebs_volume.data[0]",
            resource_id="arn:aws:ec2:us-east-1:123456789012:volume/vol-0abc123def456",
            state=MOCK_EBS_STATE,
            target_volume_type="gp3",
        )

        assert proposal is not None
        # io2 → gp3: type change
        type_change = [c for c in proposal.changes if c.field == "type"]
        assert len(type_change) == 1
        assert type_change[0].old_value == "io2"
        assert type_change[0].new_value == "gp3"

    def test_returns_none_if_no_changes(self):
        """Should return None if no changes are actually needed."""
        proposal = generate_ebs_modify_proposal(
            resource_address="aws_ebs_volume.data[0]",
            resource_id="arn:aws:ec2:us-east-1:123456789012:volume/vol-0abc123def456",
            state=MOCK_EBS_STATE,
            target_size_gb=500,  # Same as current
        )

        assert proposal is None

    def test_risk_factor_for_shrink(self):
        """Should warn about filesystem resizing when shrinking."""
        proposal = generate_ebs_modify_proposal(
            resource_address="aws_ebs_volume.data[0]",
            resource_id="arn:aws:ec2:...",
            state=MOCK_EBS_STATE,
            target_size_gb=100,
        )

        assert proposal is not None
        assert any("filesystem" in rf.lower() for rf in proposal.risk_factors)


# ═══════════════════════════════════════════════════════════════
#  Tests: Batch Proposal Generation
# ═══════════════════════════════════════════════════════════════


class TestGenerateProposals:
    """Tests for high-level batch proposal generation."""

    def test_generates_multiple_proposals(self):
        """Should generate proposals for multiple resource analyses."""
        analyses = [
            {
                "resource_id": "arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123def456",
                "resource_address": "aws_instance.web[0]",
                "resource_type": "ec2_instance",
            },
            {
                "resource_id": "arn:aws:ec2:us-east-1:123456789012:volume/vol-0abc123def456",
                "resource_address": "aws_ebs_volume.data[0]",
                "resource_type": "ebs_volume",
                "target_size_gb": 100,
            },
        ]

        proposals = generate_proposals(
            state=MOCK_EC2_STATE,
            resource_analyses=analyses,
        )

        # Note: The second analysis uses MOCK_EC2_STATE which has no EBS volumes,
        # so only the EC2 proposal should be generated
        assert len(proposals) == 1
        assert proposals[0].resource_type == ResourceType.EC2_INSTANCE

    def test_handles_empty_analyses(self):
        """Should return empty list for no analyses."""
        proposals = generate_proposals(
            state=MOCK_EC2_STATE,
            resource_analyses=[],
        )
        assert proposals == []

    def test_skips_unsupported_types(self):
        """Should skip resource types that aren't supported."""
        analyses = [
            {
                "resource_id": "arn:aws:rds:...",
                "resource_address": "aws_db_instance.main",
                "resource_type": "rds_instance",
            },
        ]

        proposals = generate_proposals(
            state=MOCK_EC2_STATE,
            resource_analyses=analyses,
        )
        assert proposals == []


# ═══════════════════════════════════════════════════════════════
#  Tests: Proposal Serialization
# ═══════════════════════════════════════════════════════════════


class TestIaCProposalModel:
    """Tests for the IaCProposal Pydantic model."""

    def test_to_hcl_summary(self):
        """Should generate a readable HCL summary."""
        from finops_swarm.models.schemas import IaCProposal, ResourceChange, ResourceType, ChangeType

        proposal = IaCProposal(
            resource_id="arn:aws:ec2:...",
            resource_type=ResourceType.EC2_INSTANCE,
            terraform_resource_address="aws_instance.web[0]",
            change_type=ChangeType.RESIZE,
            changes=[
                ResourceChange(
                    field="instance_type",
                    old_value="m5.xlarge",
                    new_value="m5.large",
                    change_category="modification",
                ),
            ],
            current_config={"instance_type": "m5.xlarge"},
            target_config={"instance_type": "m5.large"},
        )

        summary = proposal.to_hcl_summary()
        assert "aws_instance.web[0]" in summary
        assert "m5.xlarge" in summary
        assert "m5.large" in summary

    def test_serializes_to_json(self):
        """Should serialize to JSON for Kafka/Temporal."""
        from finops_swarm.models.schemas import IaCProposal, ResourceChange, ResourceType, ChangeType

        proposal = IaCProposal(
            resource_id="arn:aws:ec2:...",
            resource_type=ResourceType.EC2_INSTANCE,
            terraform_resource_address="aws_instance.web[0]",
            change_type=ChangeType.RESIZE,
            changes=[
                ResourceChange(
                    field="instance_type",
                    old_value="m5.xlarge",
                    new_value="m5.large",
                    change_category="modification",
                ),
            ],
            current_config={},
            target_config={},
        )

        serialized = proposal.model_dump(mode="json")
        assert serialized["change_type"] == "resize"
        assert serialized["resource_type"] == "ec2_instance"
        assert len(serialized["changes"]) == 1
        assert serialized["changes"][0]["field"] == "instance_type"
