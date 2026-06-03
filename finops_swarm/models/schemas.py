"""
Pydantic schemas for the Telemetry & Anomaly Agent.

These models define the data contracts for all inter-agent communication
via Kafka, internal processing, and external API integration (CloudWatch,
Compute Optimizer, etc.).
"""

import uuid
from datetime import datetime
from enum import Enum
from typing import Optional, Any, Literal

# Type alias for Terraform state resource instances
TerraformResourceInstance = dict[str, Any]
TerraformState = dict[str, Any]

from pydantic import BaseModel, Field, ConfigDict, field_validator


# ═══════════════════════════════════════════════════════════════
#  Enums
# ═══════════════════════════════════════════════════════════════


class ResourceType(str, Enum):
    """AWS resource types the agent monitors."""

    EC2_INSTANCE = "ec2_instance"
    EBS_VOLUME = "ebs_volume"
    RDS_INSTANCE = "rds_instance"
    ELASTICACHE_CLUSTER = "elasticache_cluster"
    ELB = "elb"
    NAT_GATEWAY = "nat_gateway"
    LAMBDA_FUNCTION = "lambda_function"
    DYNAMODB_TABLE = "dynamodb_table"


class AnomalyCategory(str, Enum):
    """Types of cost anomalies the agent detects."""

    UNDERUTILIZED_CPU = "underutilized_cpu"
    UNDERUTILIZED_MEMORY = "underutilized_memory"
    UNATTACHED_VOLUME = "unattached_volume"
    IDLE_RDS = "idle_rds"
    OVERPROVISIONED_INSTANCE = "overprovisioned_instance"
    ORPHAN_SNAPSHOT = "orphan_snapshot"
    UNUSED_ELASTIC_IP = "unused_elastic_ip"


class Severity(str, Enum):
    """Severity levels for anomaly events."""

    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"

    @property
    def priority(self) -> int:
        """Numeric priority for sorting/filtering."""
        mapping = {
            Severity.CRITICAL: 0,
            Severity.HIGH: 1,
            Severity.MEDIUM: 2,
            Severity.LOW: 3,
        }
        return mapping[self]


class Finding(str, Enum):
    """AWS Compute Optimizer finding types."""

    UNDERPROVISIONED = "Underprovisioned"
    OVERPROVISIONED = "Overprovisioned"
    OPTIMIZED = "Optimized"
    NOT_OPTIMIZED = "NotOptimized"


# ═══════════════════════════════════════════════════════════════
#  Data Models
# ═══════════════════════════════════════════════════════════════


class MetricDataPoint(BaseModel):
    """A single CloudWatch metric datapoint."""

    model_config = ConfigDict(frozen=True)

    timestamp: datetime
    value: float
    unit: str = "Percent"


class ViolationDetails(BaseModel):
    """Details about a specific metric violation."""

    model_config = ConfigDict(frozen=True)

    metric_name: str = Field(..., description="CloudWatch metric name")
    threshold: float = Field(..., description="Threshold that was violated")
    actual_value: float = Field(..., description="Actual metric value")
    violation_duration_hours: int = Field(
        ..., ge=1, description="How long the violation has persisted"
    )
    peak_usage_last_week: Optional[float] = Field(
        None, description="Peak metric value in the last 7 days"
    )


class ComputeOptimizerRecommendation(BaseModel):
    """Recommendation from AWS Compute Optimizer for a resource."""

    model_config = ConfigDict(frozen=True)

    finding: Finding = Field(..., description="Optimization finding")
    current_instance_type: str = Field(
        "", description="Current instance type (e.g., m5.xlarge)"
    )
    recommended_instance_type: Optional[str] = Field(
        None, description="Recommended instance type"
    )
    reason_codes: list[str] = Field(
        default_factory=list, description="Reason codes for the finding"
    )
    performance_risk: float = Field(
        0.0, ge=0.0, le=1.0, description="Performance risk score"
    )


class TelemetryData(BaseModel):
    """Raw telemetry data gathered about a resource."""

    model_config = ConfigDict(from_attributes=True)

    tags: dict[str, str] = Field(
        default_factory=dict, description="AWS resource tags"
    )
    current_instance_type: Optional[str] = Field(
        None, description="e.g., m5.xlarge"
    )
    current_monthly_cost: float = Field(
        0.0, description="Estimated monthly cost in USD"
    )
    auto_scaling_group_name: Optional[str] = Field(
        None, description="If part of an ASG"
    )
    environment: Optional[str] = Field(
        None,
        description="Environment label (production, staging, dev)",
    )
    vpc_id: Optional[str] = Field(None, description="VPC ID the resource resides in")
    availability_zone: Optional[str] = Field(
        None, description="Availability zone"
    )
    metric_datapoints: list[MetricDataPoint] = Field(
        default_factory=list,
        description="Raw metric datapoints for the lookback window",
    )


class DetectionResult(BaseModel):
    """Result of running anomaly detection on a resource."""

    model_config = ConfigDict(frozen=True)

    resource_id: str = Field(..., description="ARN of the resource")
    resource_type: ResourceType = Field(..., description="Type of resource")
    anomaly_category: AnomalyCategory = Field(
        ..., description="Category of anomaly found"
    )
    severity: Severity = Field(..., description="Severity level")
    violation_details: ViolationDetails = Field(
        ..., description="Details of the violation"
    )
    telemetry: TelemetryData = Field(..., description="Enriched telemetry data")
    compute_optimizer_rec: Optional[ComputeOptimizerRecommendation] = Field(
        None, description="Compute Optimizer recommendation if available"
    )
    detected_at: datetime = Field(
        default_factory=datetime.utcnow,
        description="ISO 8601 UTC timestamp of detection",
    )
    is_actionable: bool = Field(
        True,
        description="Whether this anomaly is safe to act on",
    )
    skip_reason: Optional[str] = Field(
        None,
        description="Why this anomaly was skipped (if not actionable)",
    )


# ═══════════════════════════════════════════════════════════════
#  IaC Proposal Models
# ═══════════════════════════════════════════════════════════════


class ChangeType(str, Enum):
    """Types of IaC changes the refactoring agent can generate."""

    RESIZE = "resize"
    TERMINATE = "terminate"
    DELETE = "delete"
    MODIFY = "modify"
    CREATE = "create"


class ResourceChange(BaseModel):
    """A single field-level change within a resource."""

    model_config = ConfigDict(frozen=True)

    field: str = Field(..., description="Terraform attribute path (e.g., instance_type)")
    old_value: Optional[Any] = Field(None, description="Current value")
    new_value: Optional[Any] = Field(None, description="Proposed new value")
    change_category: str = Field(
        "modification",
        description="Category: modification, addition, removal",
    )


class IaCProposal(BaseModel):
    """
    A proposal for a specific Infrastructure-as-Code change.

    Generated by the IaC Refactoring Agent and consumed by:
      - Digital Twin Simulator (to run terraform plan)
      - HITL Approver (to display the change to humans)
      - Remediation Executor (to apply the change)
    """

    model_config = ConfigDict(frozen=True)

    proposal_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="Unique identifier for this proposal",
    )
    resource_id: str = Field(..., description="ARN of the resource to change")
    resource_type: ResourceType = Field(..., description="Type of resource")
    terraform_resource_address: str = Field(
        ..., description="Terraform address (e.g., aws_instance.web[0])"
    )
    change_type: ChangeType = Field(
        ..., description="Type of change proposed"
    )
    changes: list[ResourceChange] = Field(
        ..., description="Field-level changes to apply"
    )
    current_config: dict[str, Any] = Field(
        default_factory=dict,
        description="Full current resource configuration snapshot",
    )
    target_config: dict[str, Any] = Field(
        default_factory=dict,
        description="Full target resource configuration snapshot",
    )
    hcl_diff: str = Field(
        "", description="Human-readable HCL diff (e.g., 'instance_type: m5.xlarge → m5.large')"
    )
    estimated_monthly_savings: float = Field(
        0.0, description="Estimated cost savings in USD/month"
    )
    requires_recreation: bool = Field(
        False,
        description="Whether this change forces resource recreation (destroy + create)",
    )
    risk_factors: list[str] = Field(
        default_factory=list,
        description="Identified risks for this specific change",
    )

    def to_hcl_summary(self) -> str:
        """Generate a human-readable summary of the HCL diff."""
        lines = [f"resource \"{self.terraform_resource_address}\" {{"]
        for change in self.changes:
            lines.append(
                f"  {change.field}: \"{change.old_value}\" → \"{change.new_value}\""
            )
        lines.append("}")
        return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════
#  Simulation Result Models
# ═══════════════════════════════════════════════════════════════


class SimulationStatus(str, Enum):
    """Status of a digital twin simulation run."""

    PENDING = "pending"
    PLAN_RUNNING = "plan_running"
    PLAN_FAILED = "plan_failed"
    PLAN_ERRORED = "plan_errored"
    CHECKOV_RUNNING = "checkov_running"
    PASSED = "passed"
    FAILED = "failed"
    ERROR = "error"


class PolicyCheckResult(str, Enum):
    """Result of a single policy check."""

    PASSED = "PASSED"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class PolicyViolation(BaseModel):
    """A single policy compliance finding from Checkov."""

    model_config = ConfigDict(frozen=True)

    check_id: str = Field(..., description="Checkov policy ID (e.g., CKV_AWS_1)")
    check_name: str = Field(..., description="Human-readable check description")
    file_path: str = Field("", description="File path of the violation")
    resource: str = Field("", description="Terraform resource address")
    severity: str = Field("MEDIUM", description="Severity: LOW, MEDIUM, HIGH, CRITICAL")
    status: PolicyCheckResult = Field(
        ..., description="PASSED, FAILED, or SKIPPED"
    )
    guideline: Optional[str] = Field(
        None, description="URL or description for remediation guidance"
    )


class ResourceChangeSummary(BaseModel):
    """Summary of resource changes from a Terraform plan."""

    model_config = ConfigDict(frozen=True)

    add: int = Field(0, description="Number of resources to create")
    change: int = Field(0, description="Number of resources to modify")
    destroy: int = Field(0, description="Number of resources to delete")
    operation: str = Field("plan", description="Terraform operation type")


class PlanResourceChange(BaseModel):
    """A single resource change detected in the Terraform plan."""

    model_config = ConfigDict(frozen=True)

    address: str = Field(..., description="Terraform resource address")
    actions: list[str] = Field(
        ..., description="Actions: create, update, delete, no-op, read"
    )
    change_summary: str = Field(
        "", description="Human-readable change summary"
    )
    before: dict[str, Any] = Field(
        default_factory=dict, description="Resource state before change"
    )
    after: dict[str, Any] = Field(
        default_factory=dict, description="Resource state after change"
    )


class StateValidationResult(BaseModel):
    """Result of validating Terraform state consistency."""

    model_config = ConfigDict(frozen=True)

    is_valid: bool = Field(True, description="Whether state is consistent")
    issues: list[str] = Field(
        default_factory=list, description="Validation issues found"
    )
    serial_match: bool = Field(
        True, description="Whether state serial numbers match"
    )
    version_compatible: bool = Field(
        True, description="Whether TF version is compatible"
    )


class SimulationResult(BaseModel):
    """
    Result of running a digital twin simulation on an IaC proposal.

    This is the primary output of the Digital Twin Simulator Agent.
    It is consumed by:
      - HITL Approver (to display simulation summary to humans)
      - Remediation Executor (to verify safety before applying)
      - LangGraph Orchestrator (to decide next action)
    """

    model_config = ConfigDict(frozen=True)

    simulation_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="Unique identifier for this simulation run",
    )
    proposal_id: str = Field(
        ..., description="ID of the IaCProposal that was simulated"
    )
    status: SimulationStatus = Field(
        ..., description="Overall simulation status"
    )
    plan_summary: ResourceChangeSummary = Field(
        default_factory=ResourceChangeSummary,
        description="Summary of resource changes from Terraform plan",
    )
    resource_changes: list[PlanResourceChange] = Field(
        default_factory=list,
        description="Detailed resource-level changes from plan",
    )
    policy_violations: list[PolicyViolation] = Field(
        default_factory=list,
        description="Policy compliance violations from Checkov",
    )
    state_validation: StateValidationResult = Field(
        default_factory=StateValidationResult,
        description="State consistency validation result",
    )
    error_message: Optional[str] = Field(
        None, description="Error message if simulation failed"
    )
    requires_recreation: bool = Field(
        False,
        description="Whether any resources require recreation (destroy + create)",
    )
    risk_flags: list[str] = Field(
        default_factory=list,
        description="Risk flags raised during simulation",
    )
    plan_log_url: Optional[str] = Field(
        None,
        description="URL to the full plan log (TFC) or file path (local)",
    )
    executed_at: str = Field(
        default_factory=lambda: datetime.utcnow().isoformat() + "Z",
        description="ISO 8601 UTC timestamp of simulation execution",
    )
    duration_seconds: float = Field(
        0.0, description="Total simulation duration in seconds"
    )

    @property
    def is_approved_for_apply(self) -> bool:
        """
        Whether this simulation result is safe to proceed with.

        Returns True only if:
          - Status is PASSED
          - No high-severity policy violations
          - State validation passed
          - No critical risk flags
        """
        if self.status != SimulationStatus.PASSED:
            return False

        has_critical_violations = any(
            v.severity.upper() in ("CRITICAL", "HIGH")
            and v.status == PolicyCheckResult.FAILED
            for v in self.policy_violations
        )
        if has_critical_violations:
            return False

        if not self.state_validation.is_valid:
            return False

        return True


# ═══════════════════════════════════════════════════════════════
#  Kafka Event Schemas
# ═══════════════════════════════════════════════════════════════


class AnomalyDetectedEvent(BaseModel):
    """
    Event published to Kafka when an anomaly is detected.

    This conforms to the JSON Schema defined in docs/ARCHITECTURE.md
    under "Event: AnomalyDetected".
    """

    model_config = ConfigDict(frozen=True)

    event_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="Globally unique event identifier",
    )
    event_type: Literal["AnomalyDetected"] = Field(
        default="AnomalyDetected", description="Event type discriminator"
    )
    event_version: int = Field(
        default=1, ge=1, description="Schema version for evolution"
    )
    timestamp: str = Field(
        default_factory=lambda: datetime.utcnow().isoformat() + "Z",
        description="ISO 8601 UTC timestamp of detection",
    )
    producer: str = Field(
        default="telemetry-agent-v1",
        description="Service that produced this event",
    )
    account_id: str = Field(
        ..., pattern=r"^\d{12}$", description="AWS account ID"
    )
    region: str = Field(
        ..., pattern=r"^[a-z]{2}-[a-z]+-\d{1}$", description="AWS region code"
    )
    resource_id: str = Field(
        ..., description="ARN or resource identifier"
    )
    resource_type: ResourceType = Field(
        ..., description="Type of resource"
    )
    anomaly_category: AnomalyCategory = Field(
        ..., description="Category of anomaly"
    )
    severity: Severity = Field(..., description="Severity level")
    violation_details: ViolationDetails = Field(
        ..., description="Details of the metric violation"
    )
    telemetry: TelemetryData = Field(
        ..., description="Enriched telemetry data"
    )
    compute_optimizer_rec: Optional[ComputeOptimizerRecommendation] = Field(
        None, description="Compute Optimizer recommendation if available"
    )



    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, v: str) -> str:
        """Ensure timestamp ends with Z for UTC."""
        if not v.endswith("Z"):
            v = v.rstrip("Z") + "Z"
        return v

    def to_kafka_value(self) -> dict[str, Any]:
        """Serialize to a dict suitable for Kafka JSON serialization."""
        return self.model_dump(mode="json")

    @classmethod
    def from_detection_result(
        cls,
        result: DetectionResult,
        producer: str = "telemetry-agent-v1",
    ) -> "AnomalyDetectedEvent":
        """Construct a Kafka event from a DetectionResult."""
        # Extract account_id and region from the resource ARN
        resource_parts = result.resource_id.split(":")
        account_id = resource_parts[4] if len(resource_parts) > 4 else "UNKNOWN"
        region = resource_parts[3] if len(resource_parts) > 3 else "UNKNOWN"

        return cls(
            account_id=account_id,
            region=region,
            resource_id=result.resource_id,
            resource_type=result.resource_type,
            anomaly_category=result.anomaly_category,
            severity=result.severity,
            violation_details=result.violation_details,
            telemetry=result.telemetry,
            compute_optimizer_rec=result.compute_optimizer_rec,
            producer=producer,
        )
