"""
Tests for the Safety Engine — pre-flight checks, circuit breaker, and hard mandatory rules.
"""

import asyncio
import time

import pytest

from finops_swarm.activities.safety_engine import (
    SafetyEngine,
    RemediationCircuitBreaker,
    evaluate_hard_mandatory_rules,
    _is_destroy_action,
    _is_database_resource,
    _is_production_database,
)


# ═══════════════════════════════════════════════════════════════
#  SafetyEngine Tests
# ═══════════════════════════════════════════════════════════════


class TestExtractHelpers:
    """Tests for ARN/resource ID extraction helpers."""

    def test_extract_instance_id_from_arn(self):
        """Should extract instance ID from full ARN."""
        result = SafetyEngine._extract_instance_id(
            "arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123"
        )
        assert result == "i-0abc123"

    def test_extract_instance_id_raw(self):
        """Should return raw instance ID unchanged."""
        result = SafetyEngine._extract_instance_id("i-0abc123")
        assert result == "i-0abc123"

    def test_extract_instance_id_ebs_returns_none(self):
        """Should return None for non-instance resources like EBS volumes."""
        result = SafetyEngine._extract_instance_id("vol-0abc123")
        assert result is None

    def test_extract_rds_id_from_arn(self):
        """Should extract RDS identifier from ARN."""
        result = SafetyEngine._extract_rds_id(
            "arn:aws:rds:us-east-1:123456789012:db:prod-primary"
        )
        assert result == "prod-primary"

    def test_extract_rds_id_raw(self):
        """Should return raw DB identifier."""
        result = SafetyEngine._extract_rds_id("prod-primary")
        assert result == "prod-primary"

    def test_format_arn(self):
        """Should build a valid AWS ARN."""
        arn = SafetyEngine._format_arn(
            service="ec2",
            region="us-east-1",
            account_id="123456789012",
            resource_type="instance",
            resource_id="i-0abc",
        )
        assert arn == "arn:aws:ec2:us-east-1:123456789012:instance/i-0abc"


class TestBlacklistCheck:
    """Tests for the blacklist check rule."""

    @pytest.mark.asyncio
    async def test_rds_prod_primary_matches(self):
        """Should block RDS prod-primary resources."""
        engine = SafetyEngine()
        passed, reason = await engine._check_blacklist(
            "arn:aws:rds:us-east-1:123456789012:db:prod-primary-01"
        )
        assert passed is False
        assert "blacklist" in reason.lower()

    @pytest.mark.asyncio
    async def test_nat_instance_matches(self):
        """Should block NAT gateway instances."""
        engine = SafetyEngine()
        passed, reason = await engine._check_blacklist(
            "arn:aws:ec2:us-east-1:123456789012:instance/nat-gw-01"
        )
        assert passed is False
        assert "blacklist" in reason.lower()

    @pytest.mark.asyncio
    async def test_regular_instance_passes(self):
        """Should allow regular instances."""
        engine = SafetyEngine()
        passed, reason = await engine._check_blacklist(
            "arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123"
        )
        assert passed is True
        assert reason is None

    @pytest.mark.asyncio
    async def test_ebs_volume_passes(self):
        """Should allow EBS volumes."""
        engine = SafetyEngine()
        passed, reason = await engine._check_blacklist(
            "arn:aws:ec2:us-east-1:123456789012:volume/vol-0abc"
        )
        assert passed is True
        assert reason is None


class TestProductionTagsCheck:
    """Tests for the production tags check rule."""

    @pytest.mark.asyncio
    async def test_non_ec2_resource_returns_true(self):
        """Should pass for non-EC2 resources (can't check tags)."""
        engine = SafetyEngine()
        passed, reason = await engine._check_production_tags(
            "vol-0abc123", "us-east-1"
        )
        assert passed is True
        assert reason is None

    @pytest.mark.asyncio
    async def test_no_tags_returns_true(self):
        """Should pass when no tags can be fetched."""
        engine = SafetyEngine()
        passed, reason = await engine._check_production_tags(
            "i-0abc123", "us-east-1"
        )
        # Without real AWS, describe_tags will fail → returns True (safe default)
        assert passed is True


class TestASGMembershipCheck:
    """Tests for the ASG membership check rule."""

    @pytest.mark.asyncio
    async def test_non_ec2_resource_returns_true(self):
        """Should pass for non-EC2 resources (not in ASG)."""
        engine = SafetyEngine()
        passed, reason = await engine._check_asg_membership(
            "vol-0abc123", "us-east-1"
        )
        assert passed is True

    @pytest.mark.asyncio
    async def test_instance_without_asg_returns_true(self):
        """Should pass when instance is not in an ASG."""
        engine = SafetyEngine()
        # Without real AWS, describe_auto_scaling_instances will fail → returns True
        passed, reason = await engine._check_asg_membership(
            "i-0abc123", "us-east-1"
        )
        assert passed is True


class TestRDSMultiAZCheck:
    """Tests for the RDS Multi-AZ check."""

    @pytest.mark.asyncio
    async def test_non_rds_resource_returns_true(self):
        """Should pass for non-RDS resources."""
        engine = SafetyEngine()
        passed, reason = await engine._check_rds_multi_az(
            "arn:aws:ec2:us-east-1:123456789012:instance/i-0abc", "us-east-1"
        )
        assert passed is True

    @pytest.mark.asyncio
    async def test_rds_resource_without_aws_returns_true(self):
        """Should return True when boto3 is unavailable (safe default)."""
        engine = SafetyEngine()
        passed, reason = await engine._check_rds_multi_az(
            "arn:aws:rds:us-east-1:123456789012:db:my-db", "us-east-1"
        )
        assert passed is True


class TestRecentCPUBurstCheck:
    """Tests for the recent CPU burst check."""

    @pytest.mark.asyncio
    async def test_non_ec2_returns_true(self):
        """Should pass for non-EC2 resources."""
        engine = SafetyEngine()
        passed, reason = await engine._check_recent_cpu_burst("vol-0abc", "us-east-1")
        assert passed is True

    @pytest.mark.asyncio
    async def test_instance_without_aws_returns_true(self):
        """Should return True when CloudWatch is unavailable (safe default)."""
        engine = SafetyEngine()
        passed, reason = await engine._check_recent_cpu_burst("i-0abc", "us-east-1")
        assert passed is True


class TestRunAllChecks:
    """Tests for the aggregate run_all_checks method."""

    @pytest.mark.asyncio
    async def test_blacklisted_resource_blocked(self):
        """Should block blacklisted resources even without AWS."""
        engine = SafetyEngine()
        result = await engine.run_all_checks(
            resource_id="arn:aws:rds:us-east-1:123456789012:db:prod-primary-01",
            account_id="123456789012",
            region="us-east-1",
        )
        assert result["passed"] is False
        assert len(result["failures"]) >= 1
        assert any("blacklist" in f.lower() for f in result["failures"])

    @pytest.mark.asyncio
    async def test_regular_resource_returns_passed(self):
        """Should pass for regular resources (AWS checks fail safely)."""
        engine = SafetyEngine()
        result = await engine.run_all_checks(
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123",
            account_id="123456789012",
            region="us-east-1",
        )
        # Blacklist passes, other checks fail safely → passed
        assert result["passed"] is True

    @pytest.mark.asyncio
    async def test_check_results_contains_all_checks(self):
        """Should report individual check results."""
        engine = SafetyEngine()
        result = await engine.run_all_checks(
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123",
            account_id="123456789012",
            region="us-east-1",
        )
        expected_checks = {
            "blacklist", "production_tags", "asg_membership",
            "rds_multi_az", "recent_cpu_burst",
        }
        assert expected_checks.issubset(result["check_results"].keys())


# ═══════════════════════════════════════════════════════════════
#  Circuit Breaker Tests
# ═══════════════════════════════════════════════════════════════


class TestCircuitBreaker:
    """Tests for the RemediationCircuitBreaker."""

    @pytest.mark.asyncio
    async def test_initial_state_is_closed(self):
        """Should start in CLOSED state."""
        await RemediationCircuitBreaker.reset_all()
        breaker = await RemediationCircuitBreaker.get("test")
        assert breaker.state == "CLOSED"

    @pytest.mark.asyncio
    async def test_can_execute_when_closed(self):
        """Should allow execution when CLOSED."""
        await RemediationCircuitBreaker.reset_all()
        breaker = await RemediationCircuitBreaker.get("test")
        assert await breaker.can_execute() is True

    @pytest.mark.asyncio
    async def test_record_success_keeps_closed(self):
        """Should stay CLOSED after success."""
        await RemediationCircuitBreaker.reset_all()
        breaker = await RemediationCircuitBreaker.get("test-success")
        assert breaker.state == "CLOSED"
        await breaker.record_success()
        assert breaker.state == "CLOSED"

    @pytest.mark.asyncio
    async def test_trips_to_open_after_threshold(self):
        """Should transition to OPEN after failure_threshold failures."""
        await RemediationCircuitBreaker.reset_all()
        breaker = await RemediationCircuitBreaker.get("test-trip")

        # Record failures up to threshold
        for i in range(breaker.failure_threshold):
            await breaker.record_failure()

        assert breaker.state == "OPEN"
        assert await breaker.can_execute() is False

    @pytest.mark.asyncio
    async def test_allows_execution_after_cooldown(self):
        """Should allow execution (HALF_OPEN) after cooldown elapses."""
        await RemediationCircuitBreaker.reset_all()
        # Use very short cooldown for testing
        breaker = RemediationCircuitBreaker(
            name="test-cooldown",
            failure_threshold=2,
            window_seconds=300,
            cooldown_seconds=0.01,  # 10ms cooldown
        )

        await breaker.record_failure()
        await breaker.record_failure()
        assert breaker.state == "OPEN"

        # Wait for cooldown to elapse
        await asyncio.sleep(0.02)

        assert await breaker.can_execute() is True
        assert breaker.state == "HALF_OPEN"

    @pytest.mark.asyncio
    async def test_success_resets_to_closed(self):
        """Should reset to CLOSED after recording success from HALF_OPEN."""
        await RemediationCircuitBreaker.reset_all()
        breaker = RemediationCircuitBreaker(
            name="test-reset",
            failure_threshold=2,
            window_seconds=300,
            cooldown_seconds=0.01,
        )

        await breaker.record_failure()
        await breaker.record_failure()
        assert breaker.state == "OPEN"

        await asyncio.sleep(0.02)
        await breaker.can_execute()  # Transitions to HALF_OPEN
        await breaker.record_success()
        assert breaker.state == "CLOSED"

    @pytest.mark.asyncio
    async def test_get_returns_singleton(self):
        """Should return the same instance for the same name."""
        await RemediationCircuitBreaker.reset_all()
        b1 = await RemediationCircuitBreaker.get("singleton-test")
        b2 = await RemediationCircuitBreaker.get("singleton-test")
        assert b1 is b2

    @pytest.mark.asyncio
    async def test_different_names_different_instances(self):
        """Should return different instances for different names."""
        await RemediationCircuitBreaker.reset_all()
        b1 = await RemediationCircuitBreaker.get("breaker-a")
        b2 = await RemediationCircuitBreaker.get("breaker-b")
        assert b1 is not b2

    @pytest.mark.asyncio
    async def test_failure_count_tracks_window(self):
        """Should report accurate failure count within the sliding window."""
        await RemediationCircuitBreaker.reset_all()
        breaker = RemediationCircuitBreaker(
            name="test-count",
            failure_threshold=10,
            window_seconds=300,
            cooldown_seconds=900,
        )
        assert breaker.failure_count == 0
        await breaker.record_failure()
        assert breaker.failure_count == 1
        await breaker.record_failure()
        assert breaker.failure_count == 2


# ═══════════════════════════════════════════════════════════════
#  Hard Mandatory Rules Tests
# ═══════════════════════════════════════════════════════════════


class TestIsDestroyAction:
    """Tests for _is_destroy_action helper."""

    def test_destroy_action(self):
        assert _is_destroy_action({"change_type": "destroy"}) is True

    def test_delete_action(self):
        assert _is_destroy_action({"change_type": "delete"}) is True

    def test_terminate_action(self):
        assert _is_destroy_action({"change_type": "terminate"}) is True

    def test_resize_is_not_destroy(self):
        assert _is_destroy_action({"change_type": "resize"}) is False

    def test_modify_is_not_destroy(self):
        assert _is_destroy_action({"change_type": "modify"}) is False


class TestIsDatabaseResource:
    """Tests for _is_database_resource helper."""

    def test_aws_db_instance(self):
        assert _is_database_resource("aws_db_instance.prod-db") is True

    def test_aws_rds_cluster(self):
        assert _is_database_resource("aws_rds_cluster.prod-cluster") is True

    def test_aws_dynamodb_table(self):
        assert _is_database_resource("aws_dynamodb_table.users") is True

    def test_aws_elasticache_cluster(self):
        assert _is_database_resource("aws_elasticache_cluster.cache") is True

    def test_aws_instance_not_database(self):
        assert _is_database_resource("aws_instance.web") is False

    def test_aws_ebs_volume_not_database(self):
        assert _is_database_resource("aws_ebs_volume.data") is False


class TestIsProductionDatabase:
    """Tests for _is_production_database helper."""

    def test_prod_in_address(self):
        assert _is_production_database("aws_db_instance.prod-primary") is True

    def test_production_in_address(self):
        assert _is_production_database("aws_rds_cluster.production-cluster") is True

    def test_live_in_address(self):
        assert _is_production_database("aws_db_instance.app-live-db") is True

    def test_staging_not_production(self):
        assert _is_production_database("aws_db_instance.staging-db") is False

    def test_dev_not_production(self):
        assert _is_production_database("aws_db_instance.dev-db") is False


class TestEvaluateHardMandatoryRules:
    """Tests for evaluate_hard_mandatory_rules."""

    @pytest.mark.asyncio
    async def test_block_production_db_destroy(self):
        """Should block destroy of a production database."""
        proposals = [
            {
                "terraform_resource_address": "aws_db_instance.prod-primary",
                "change_type": "destroy",
            }
        ]
        result = await evaluate_hard_mandatory_rules(proposals)
        assert result["blocked"] is True
        assert "BLOCKED" in result["details"]

    @pytest.mark.asyncio
    async def test_allow_production_db_resize(self):
        """Should allow resize (not destroy) of production DB."""
        proposals = [
            {
                "terraform_resource_address": "aws_db_instance.prod-primary",
                "change_type": "resize",
            }
        ]
        result = await evaluate_hard_mandatory_rules(proposals)
        assert result["blocked"] is False

    @pytest.mark.asyncio
    async def test_allow_staging_db_destroy(self):
        """Should allow destroy of non-production DB."""
        proposals = [
            {
                "terraform_resource_address": "aws_db_instance.staging-db",
                "change_type": "destroy",
            }
        ]
        result = await evaluate_hard_mandatory_rules(proposals)
        assert result["blocked"] is False

    @pytest.mark.asyncio
    async def test_allow_regular_instance_destroy(self):
        """Should allow destroy of regular EC2 instances."""
        proposals = [
            {
                "terraform_resource_address": "aws_instance.web-server",
                "change_type": "destroy",
            }
        ]
        result = await evaluate_hard_mandatory_rules(proposals)
        assert result["blocked"] is False

    @pytest.mark.asyncio
    async def test_empty_proposals_not_blocked(self):
        """Should pass with empty proposals."""
        result = await evaluate_hard_mandatory_rules([])
        assert result["blocked"] is False
        assert result["details"] == ""
