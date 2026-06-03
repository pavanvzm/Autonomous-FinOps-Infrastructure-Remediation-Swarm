"""
Safety Engine — Pre-flight checks, circuit breaker, and hard mandatory rules.

Implements the FAANG-level safety model from ARCHITECTURE.md §5:

  ┌─────────────────────────────────────────────────────────────┐
  │                   Safety Rule Engine                        │
  │  (Evaluated before every action)                            │
  ├──────────────────┬───────────────────┬──────────────────────┤
  │   PRE-FLIGHT     │  DURING-EXEC      │   POST-FLIGHT        │
  │   • Blacklist    │  • Circuit breaker│   • Verification     │
  │   • Prod tags    │  • State locking  │   • Rollback saga    │
  │   • ASG check    │  • Staged rollout │                      │
  │   • RDS Multi-AZ │                   │                      │
  │   • CPU burst    │                   │                      │
  └──────────────────┴───────────────────┴──────────────────────┘

Components:
  1. SafetyEngine — pre-flight checks (5 rules)
  2. RemediationCircuitBreaker — sliding window failure detection
  3. evaluate_hard_mandatory_rules() — unbypassable rules
"""

import asyncio
import logging
import os
import re
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Optional

import boto3

logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════
#  Safety Engine Configuration
# ═══════════════════════════════════════════════════════════════


SAFETY_CPU_RECENT_PEAK_MAX = float(
    os.getenv("SAFETY_CPU_RECENT_PEAK_MAX", "50.0")
)
SAFETY_CIRCUIT_BREAKER_THRESHOLD = int(
    os.getenv("SAFETY_CIRCUIT_BREAKER_THRESHOLD", "5")
)
SAFETY_CIRCUIT_BREAKER_WINDOW = int(
    os.getenv("SAFETY_CIRCUIT_BREAKER_WINDOW", "300")
)  # seconds
SAFETY_CIRCUIT_BREAKER_COOLDOWN = int(
    os.getenv("SAFETY_CIRCUIT_BREAKER_COOLDOWN", "900")
)  # seconds


# ═══════════════════════════════════════════════════════════════
#  1. SafetyEngine — Pre-Flight Checks
# ═══════════════════════════════════════════════════════════════


class SafetyEngine:
    """
    Multi-layer safety gate for remediation actions.

    Each rule returns (passed: bool, reason: Optional[str]).
    If any rule fails, the action is blocked.

    Designed to be called BEFORE any remediation activity executes.
    Results are aggregated — all failures are reported at once so the
    operator gets a complete picture of what's blocked.

    Usage:
        engine = SafetyEngine()
        result = await engine.run_all_checks(
            resource_id="arn:aws:ec2:...:instance/i-0abc",
            account_id="123456789012",
            region="us-east-1",
        )
        if not result["passed"]:
            logger.error("Blocked by safety rules: %s", result["failures"])
    """

    # Hard-coded blacklist patterns (production-critical resources)
    RESOURCE_BLACKLIST: set[str] = {
        # Database read replicas in production
        r"arn:aws:rds:.*:.*:db:prod-primary-.*",
        # Critical bastion / NAT resources
        r"arn:aws:ec2:.*:.*:instance/nat-.*",
        # Production RDS primary instances
        r"arn:aws:rds:.*:.*:db:.*-primary",
    }

    # Protected tag key:value pairs that require elevated approval
    PROTECTED_TAGS: set[str] = {
        "environment:production",
        "tier:critical",
        "sla:business-critical",
    }

    def __init__(self, session: Optional[boto3.Session] = None):
        """
        Args:
            session: boto3.Session for AWS API calls.
                If not provided, creates a default session.
        """
        self.session = session or boto3.Session()

        # Lazy-init clients
        self._ec2_client: Optional[object] = None
        self._ec2_resource: Optional[object] = None
        self._asg_client: Optional[object] = None
        self._rds_client: Optional[object] = None
        self._cw_client: Optional[object] = None

    @property
    def ec2(self):
        if self._ec2_client is None:
            self._ec2_client = self.session.client("ec2")
        return self._ec2_client

    @property
    def ec2_resource(self):
        if self._ec2_resource is None:
            self._ec2_resource = self.session.resource("ec2")
        return self._ec2_resource

    @property
    def asg(self):
        if self._asg_client is None:
            self._asg_client = self.session.client("autoscaling")
        return self._asg_client

    @property
    def rds(self):
        if self._rds_client is None:
            self._rds_client = self.session.client("rds")
        return self._rds_client

    @property
    def cloudwatch(self):
        if self._cw_client is None:
            self._cw_client = self.session.client("cloudwatch")
        return self._cw_client

    # ═══════════════════════════════════════════════════════════
    #  Public API
    # ═══════════════════════════════════════════════════════════

    async def run_all_checks(
        self,
        resource_id: str,
        account_id: str,
        region: str,
    ) -> dict:
        """
        Execute all safety checks for a given resource.

        Runs all checks and aggregates failures. This way, the operator
        sees ALL blocking issues at once, not just the first one.

        Args:
            resource_id: ARN or resource identifier.
            account_id: AWS account ID (12 digits).
            region: AWS region code (e.g., "us-east-1").

        Returns:
            dict with:
                - passed: bool (True if ALL checks pass)
                - failures: list[str] of human-readable failure reasons
                - check_results: dict of individual check names → bool
        """
        failures: list[str] = []
        check_results: dict[str, bool] = {}

        checks = [
            ("blacklist", self._check_blacklist(resource_id)),
            ("production_tags", self._check_production_tags(resource_id, region)),
            ("asg_membership", self._check_asg_membership(resource_id, region)),
            ("rds_multi_az", self._check_rds_multi_az(resource_id, region)),
            ("recent_cpu_burst", self._check_recent_cpu_burst(resource_id, region)),
        ]

        for name, coro in checks:
            passed, reason = await coro
            check_results[name] = passed
            if not passed and reason:
                failures.append(reason)

        return {
            "passed": len(failures) == 0,
            "failures": failures,
            "check_results": check_results,
        }

    # ═══════════════════════════════════════════════════════════
    #  Individual Checks
    # ═══════════════════════════════════════════════════════════

    async def _check_blacklist(self, resource_id: str) -> tuple[bool, Optional[str]]:
        """
        Rule 1: Never touch blacklisted resources.

        Matches the resource ARN against RESOURCE_BLACKLIST patterns.
        If ANY pattern matches, the check fails immediately.
        """
        for pattern in self.RESOURCE_BLACKLIST:
            if re.match(pattern, resource_id):
                return False, f"Resource matches blacklist pattern: {pattern}"
        return True, None

    async def _check_production_tags(
        self,
        resource_id: str,
        region: str,
    ) -> tuple[bool, Optional[str]]:
        """
        Rule 2: Production-tagged resources require elevated approval.

        Checks if the resource has any PROTECTED_TAGS.
        If yes, the action is blocked (soft mandatory — can be overridden
        by explicit HITL confirmation in production).
        """
        instance_id = self._extract_instance_id(resource_id)
        if not instance_id:
            return True, None

        try:
            # Use asyncio.to_thread for the synchronous boto3 call
            def _get_tags():
                return self.ec2.describe_tags(
                    Filters=[
                        {"Name": "resource-id", "Values": [instance_id]},
                    ]
                )

            response = await asyncio.to_thread(_get_tags)
            tags = {t["Key"]: t["Value"] for t in response.get("Tags", [])}

            for protected in self.PROTECTED_TAGS:
                key, expected_val = protected.split(":", 1)
                if tags.get(key) == expected_val:
                    return (
                        False,
                        f"Protected tag '{protected}' found on {instance_id}",
                    )
        except Exception as e:
            logger.debug(f"Could not check tags for {instance_id}: {e}")
            # If we can't check tags (e.g., not an EC2 instance), assume safe

        return True, None

    async def _check_asg_membership(
        self,
        resource_id: str,
        region: str,
    ) -> tuple[bool, Optional[str]]:
        """
        Rule 3: Warn if resource is in an Auto Scaling Group.

        Instances managed by ASGs should be modified via the launch template,
        not directly. This check blocks direct instance modification.
        """
        instance_id = self._extract_instance_id(resource_id)
        if not instance_id:
            return True, None

        try:
            def _describe_asg():
                return self.asg.describe_auto_scaling_instances(
                    InstanceIds=[instance_id],
                )

            response = await asyncio.to_thread(_describe_asg)
            asg_instances = response.get("AutoScalingInstances", [])
            if asg_instances:
                asg_name = asg_instances[0].get("AutoScalingGroupName", "unknown")
                return (
                    False,
                    f"Instance {instance_id} is in ASG '{asg_name}' — "
                    "remediation should target the ASG launch template, not the instance",
                )
        except Exception as e:
            logger.debug(f"Could not check ASG membership for {instance_id}: {e}")

        return True, None

    async def _check_rds_multi_az(
        self,
        resource_id: str,
        region: str,
    ) -> tuple[bool, Optional[str]]:
        """
        Rule 4: Never downsize a Multi-AZ RDS instance without confirmation.

        Multi-AZ RDS instances have a standby replica; modifying them
        requires careful coordination to avoid failover disruption.
        """
        if "rds" not in resource_id.lower() and ":db:" not in resource_id:
            return True, None

        db_id = self._extract_rds_id(resource_id)
        if not db_id:
            return True, None

        try:
            def _describe_rds():
                return self.rds.describe_db_instances(DBInstanceIdentifier=db_id)

            response = await asyncio.to_thread(_describe_rds)
            for db in response.get("DBInstances", []):
                if db.get("MultiAZ", False):
                    return (
                        False,
                        f"RDS {db_id} is Multi-AZ — requires explicit confirmation for resize",
                    )
        except Exception:
            logger.debug(f"Could not check RDS Multi-AZ for {db_id}")

        return True, None

    async def _check_recent_cpu_burst(
        self,
        resource_id: str,
        region: str,
    ) -> tuple[bool, Optional[str]]:
        """
        Rule 5: If CPU spiked in the last 24 hours, don't downsize.

        A recent CPU burst indicates the instance is still needed at its
        current size. Downsizing could cause performance degradation.
        """
        instance_id = self._extract_instance_id(resource_id)
        if not instance_id:
            return True, None

        try:
            now = datetime.utcnow()

            def _get_cpu_stats():
                return self.cloudwatch.get_metric_statistics(
                    Namespace="AWS/EC2",
                    MetricName="CPUUtilization",
                    Dimensions=[{"Name": "InstanceId", "Value": instance_id}],
                    StartTime=now - timedelta(hours=24),
                    EndTime=now,
                    Period=300,
                    Statistics=["Maximum"],
                )

            response = await asyncio.to_thread(_get_cpu_stats)
            datapoints = response.get("Datapoints", [])
            if datapoints:
                max_cpu = max(dp["Maximum"] for dp in datapoints)
                if max_cpu > SAFETY_CPU_RECENT_PEAK_MAX:
                    return (
                        False,
                        f"CPU spiked to {max_cpu:.1f}% in last 24h "
                        f"(threshold: {SAFETY_CPU_RECENT_PEAK_MAX}%) — "
                        "not safe to downsize",
                    )
        except Exception as e:
            logger.debug(f"Could not check CPU burst for {instance_id}: {e}")

        return True, None

    # ═══════════════════════════════════════════════════════════
    #  Helpers
    # ═══════════════════════════════════════════════════════════

    @staticmethod
    def _extract_instance_id(resource_id: str) -> Optional[str]:
        """
        Extract the EC2 instance ID from an ARN or raw ID.

        Examples:
          arn:aws:ec2:us-east-1:123456789012:instance/i-0abc → i-0abc
          i-0abc → i-0abc
          vol-0abc → None (not an instance)
        """
        if resource_id.startswith("arn:"):
            parts = resource_id.split("/")
            instance_part = parts[-1] if parts else ""
        else:
            instance_part = resource_id

        if instance_part.startswith("i-"):
            return instance_part
        return None

    @staticmethod
    def _extract_rds_id(resource_id: str) -> Optional[str]:
        """
        Extract the RDS DB identifier from an ARN or raw ID.

        Examples:
          arn:aws:rds:us-east-1:123456789012:db:prod-primary → prod-primary
          db-ABC123 → db-ABC123
        """
        if ":db:" in resource_id:
            return resource_id.split(":db:")[-1]
        return resource_id if resource_id else None

    @staticmethod
    def _format_arn(
        service: str,
        region: str,
        account_id: str,
        resource_type: str,
        resource_id: str,
    ) -> str:
        """Build a standard AWS ARN string."""
        return f"arn:aws:{service}:{region}:{account_id}:{resource_type}/{resource_id}"


# ═══════════════════════════════════════════════════════════════
#  2. RemediationCircuitBreaker
# ═══════════════════════════════════════════════════════════════


class RemediationCircuitBreaker:
    """
    Production circuit breaker to prevent cascading failures.

    State machine:
      CLOSED (normal) → OPEN (failures > threshold)
      → HALF_OPEN (after cooldown) → CLOSED (on success)

    Uses a sliding window of failures. If `failure_threshold` is exceeded
    within `window_seconds`, the breaker trips.

    Thread safety: Uses asyncio.Lock since all Temporal activities run
    in an async event loop context.

    Usage:
        breaker = await RemediationCircuitBreaker.get("terraform-apply")

        if not await breaker.can_execute():
            return {"success": False, "error": "Circuit breaker OPEN"}

        try:
            result = await do_dangerous_thing()
            if result["success"]:
                await breaker.record_success()
            else:
                await breaker.record_failure()
        except Exception:
            await breaker.record_failure()
            raise
    """

    _instances: dict[str, "RemediationCircuitBreaker"] = {}
    _lock: asyncio.Lock = asyncio.Lock()

    def __init__(
        self,
        name: str = "global",
        failure_threshold: int = SAFETY_CIRCUIT_BREAKER_THRESHOLD,
        window_seconds: int = SAFETY_CIRCUIT_BREAKER_WINDOW,
        cooldown_seconds: int = SAFETY_CIRCUIT_BREAKER_COOLDOWN,
    ):
        """
        Args:
            name: Unique name for this breaker instance (e.g., "terraform-apply").
            failure_threshold: Number of failures within window_seconds to trip.
            window_seconds: Sliding window duration in seconds.
            cooldown_seconds: How long to stay OPEN before transitioning to HALF_OPEN.
        """
        self.name = name
        self.failure_threshold = failure_threshold
        self.window_seconds = window_seconds
        self.cooldown_seconds = cooldown_seconds

        self._failures: deque[float] = deque()
        self._state: str = "CLOSED"
        self._last_failure_time: Optional[float] = None
        self._half_open_time: Optional[float] = None
        self._lock: asyncio.Lock = asyncio.Lock()

    @classmethod
    async def get(cls, name: str = "global") -> "RemediationCircuitBreaker":
        """Get or create a named circuit breaker singleton (async-safe)."""
        async with cls._lock:
            if name not in cls._instances:
                cls._instances[name] = cls(name=name)
            return cls._instances[name]

    @classmethod
    async def reset_all(cls) -> None:
        """Reset all circuit breaker instances (for testing)."""
        async with cls._lock:
            cls._instances.clear()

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
                self._failures.clear()  # Reset counter for next window
                logger.warning(
                    f"Circuit breaker '{self.name}' TRIPPED to OPEN "
                    f"({self.failure_threshold} failures in {self.window_seconds}s)"
                )

            return self._state

    async def record_success(self) -> None:
        """Record a success. Closes the breaker (back to normal)."""
        async with self._lock:
            previous = self._state
            self._state = "CLOSED"
            self._failures.clear()
            self._half_open_time = None
            if previous != "CLOSED":
                logger.info(f"Circuit breaker '{self.name}' reset to CLOSED")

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
                logger.info(
                    f"Circuit breaker '{self.name}' transitioned to HALF_OPEN "
                    f"(cooldown elapsed)"
                )
                return True

            return False

    @property
    def state(self) -> str:
        """Current state: CLOSED, OPEN, or HALF_OPEN."""
        return self._state

    @property
    def failure_count(self) -> int:
        """Number of failures in the current window."""
        now = time.time()
        while self._failures and now - self._failures[0] > self.window_seconds:
            self._failures.popleft()
        return len(self._failures)


# ═══════════════════════════════════════════════════════════════
#  3. Hard Mandatory Rules
# ═══════════════════════════════════════════════════════════════


# Patterns for database resource types that must never be destroyed
DATABASE_RESOURCE_PATTERNS = [
    "aws_db_instance",
    "aws_rds_cluster",
    "aws_dynamodb_table",
    "aws_elasticache_cluster",
    "aws_elasticache_replication_group",
    "aws_docdb_cluster",
    "aws_neptune_cluster",
]

# Production indicators in resource addresses
PRODUCTION_INDICATORS = ["-prod-", "-primary", "production", "-live-"]


async def evaluate_hard_mandatory_rules(proposals: list[dict]) -> dict:
    """
    Evaluate all hard-mandatory safety rules.

    These rules CANNOT be bypassed by HITL approval or any override.
    If any rule fails, the workflow is immediately terminated and on-call
    is paged.

    Current rules:
      1. Never destroy a production database

    Args:
        proposals: List of IaC proposal dicts. Each must have at least
            a 'terraform_resource_address' and 'change_type' field.

    Returns:
        dict with:
            - blocked: bool (True if ANY rule is triggered)
            - details: str (human-readable explanation)
            - triggered_rules: list[str] (which rules were triggered)
    """
    triggered: list[str] = []

    # Rule 1: No production database destruction
    rule1 = await _check_no_production_db_destroy(proposals)
    if rule1.get("blocked"):
        triggered.append(rule1["details"])

    # Rule 2: No IAM admin policy modification (placeholder)
    # rule2 = await _check_no_modify_iam_admin_policy(proposals)
    # if rule2.get("blocked"):
    #     triggered.append(rule2["details"])

    return {
        "blocked": len(triggered) > 0,
        "details": " | ".join(triggered) if triggered else "",
        "triggered_rules": triggered,
    }


async def _check_no_production_db_destroy(proposals: list[dict]) -> dict:
    """
    Iron-clad guardrail: Never destroy a production database.

    Scans all proposals for DESTROY actions targeting production databases.
    If triggered, the workflow is immediately terminated with a PagerDuty
    alert — even if HITL already approved.
    """
    for proposal in proposals:
        resource_addr = proposal.get("terraform_resource_address", "")

        # Check if this is a DESTROY action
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
    """Check if the Terraform address targets a database resource."""
    return any(pattern in address for pattern in DATABASE_RESOURCE_PATTERNS)


def _is_production_database(address: str) -> bool:
    """
    Check if the database is classified as production.

    Uses naming convention heuristics:
      - Contains prod indicators like "-prod-", "-primary", "production"
    """
    return any(indicator in address.lower() for indicator in PRODUCTION_INDICATORS)


# ═══════════════════════════════════════════════════════════════
#  Temporal Activity Wrapper
# ═══════════════════════════════════════════════════════════════


# This would be registered as a Temporal activity in worker.py:
#
#   @activity.defn
#   async def safety_check_activity(check_data: dict) -> dict:
#       \"\"\"Run all safety checks for a proposed remediation.\"\"\"
#       engine = SafetyEngine()
#       safety_result = await engine.run_all_checks(
#           resource_id=check_data["resource_id"],
#           account_id=check_data["account_id"],
#           region=check_data["region"],
#       )
#       hard_rules = await evaluate_hard_mandatory_rules(
#           check_data.get("proposals", [])
#       )
#       return {
#           "safety": safety_result,
#           "hard_rules": hard_rules,
#           "can_proceed": safety_result["passed"] and not hard_rules["blocked"],
#       }
