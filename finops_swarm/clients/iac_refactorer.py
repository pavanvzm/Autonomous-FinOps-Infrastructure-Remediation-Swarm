"""
IaC Refactoring Agent — Core Engine.

Reads Terraform state for a given resource, determines the optimal
resize/modification target, and generates structured IaCProposal objects.

Supported operations:
  - EC2 instance type downgrade (e.g., m5.xlarge → m5.large)
  - EBS volume size reduction (e.g., 500GB → 100GB)
  - EBS volume type change (e.g., io2 → gp3)

Architecture:
  1. TerraformStateReader loads the current state (from TFC API or file)
  2. ResourceMatcher finds the target resource in the state
  3. ChangeComputer determines what fields change and how
  4. IaCProposalBuilder assembles the final proposal with HCL diff
"""

import logging
from typing import Optional

from finops_swarm.models.schemas import (
    ChangeType,
    IaCProposal,
    ResourceChange,
    ResourceType,
    TerraformResourceInstance,
    TerraformState,
)

logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════
#  Cost Estimation Data
# ═══════════════════════════════════════════════════════════════

# Approximate hourly on-demand costs for common EC2 types (us-east-1)
# Used to estimate savings from a resize proposal.
EC2_COST_PER_HOUR: dict[str, float] = {
    # t3 burstable
    "t3.nano": 0.0052, "t3.micro": 0.0104, "t3.small": 0.0208,
    "t3.medium": 0.0416, "t3.large": 0.0832, "t3.xlarge": 0.1664,
    "t3.2xlarge": 0.3328,
    # t3a
    "t3a.nano": 0.0047, "t3a.micro": 0.0094, "t3a.small": 0.0188,
    "t3a.medium": 0.0376, "t3a.large": 0.0752, "t3a.xlarge": 0.1504,
    # m5 general purpose
    "m5.large": 0.096, "m5.xlarge": 0.192, "m5.2xlarge": 0.384,
    "m5.4xlarge": 0.768, "m5.8xlarge": 1.536, "m5.12xlarge": 2.304,
    "m5.16xlarge": 3.072, "m5.24xlarge": 4.608,
    # m5a
    "m5a.large": 0.086, "m5a.xlarge": 0.172, "m5a.2xlarge": 0.344,
    "m5a.4xlarge": 0.688, "m5a.8xlarge": 1.376,
    # m5n
    "m5n.large": 0.119, "m5n.xlarge": 0.238, "m5n.2xlarge": 0.476,
    # m6i
    "m6i.large": 0.096, "m6i.xlarge": 0.192, "m6i.2xlarge": 0.384,
    "m6i.4xlarge": 0.768, "m6i.8xlarge": 1.536,
    # m6g (Graviton)
    "m6g.medium": 0.0385, "m6g.large": 0.077, "m6g.xlarge": 0.154,
    "m6g.2xlarge": 0.308, "m6g.4xlarge": 0.616,
    # c5 compute optimized
    "c5.large": 0.085, "c5.xlarge": 0.17, "c5.2xlarge": 0.34,
    "c5.4xlarge": 0.68, "c5.9xlarge": 1.53, "c5.12xlarge": 2.04,
    "c5.18xlarge": 3.06, "c5.24xlarge": 4.08,
    # c6g (Graviton compute)
    "c6g.medium": 0.034, "c6g.large": 0.068, "c6g.xlarge": 0.136,
    "c6g.2xlarge": 0.272, "c6g.4xlarge": 0.544,
    # r5 memory optimized
    "r5.large": 0.126, "r5.xlarge": 0.252, "r5.2xlarge": 0.504,
    "r5.4xlarge": 1.008, "r5.8xlarge": 2.016, "r5.12xlarge": 3.024,
    "r5.16xlarge": 4.032, "r5.24xlarge": 6.048,
    # r6g (Graviton memory)
    "r6g.medium": 0.0504, "r6g.large": 0.1008, "r6g.xlarge": 0.2016,
    "r6g.2xlarge": 0.4032, "r6g.4xlarge": 0.8064,
    # i3 storage optimized
    "i3.large": 0.156, "i3.xlarge": 0.312, "i3.2xlarge": 0.624,
    "i3.4xlarge": 1.248, "i3.8xlarge": 2.496,
}

HOURS_PER_MONTH = 730

# EBS cost per GB-month by volume type
EBS_COST_PER_GB_MONTH: dict[str, float] = {
    "gp3": 0.08,
    "gp2": 0.10,
    "io1": 0.125,
    "io2": 0.125,
    "st1": 0.045,
    "sc1": 0.025,
    "standard": 0.05,
}


# ═══════════════════════════════════════════════════════════════
#  Instance Type Downsize Computation
# ═══════════════════════════════════════════════════════════════


# Tier ordering: smaller → larger within each family
INSTANCE_TIER_WITHIN_FAMILY: dict[str, list[str]] = {
    # Each family tier list from smallest to largest
    "t3": ["t3.nano", "t3.micro", "t3.small", "t3.medium", "t3.large",
           "t3.xlarge", "t3.2xlarge"],
    "t3a": ["t3a.nano", "t3a.micro", "t3a.small", "t3a.medium", "t3a.large",
            "t3a.xlarge", "t3a.2xlarge"],
    "m5": ["m5.large", "m5.xlarge", "m5.2xlarge", "m5.4xlarge",
           "m5.8xlarge", "m5.12xlarge", "m5.16xlarge", "m5.24xlarge"],
    "m5a": ["m5a.large", "m5a.xlarge", "m5a.2xlarge", "m5a.4xlarge", "m5a.8xlarge"],
    "m5n": ["m5n.large", "m5n.xlarge", "m5n.2xlarge"],
    "m6i": ["m6i.large", "m6i.xlarge", "m6i.2xlarge", "m6i.4xlarge", "m6i.8xlarge"],
    "m6g": ["m6g.medium", "m6g.large", "m6g.xlarge", "m6g.2xlarge", "m6g.4xlarge"],
    "c5": ["c5.large", "c5.xlarge", "c5.2xlarge", "c5.4xlarge",
           "c5.9xlarge", "c5.12xlarge", "c5.18xlarge", "c5.24xlarge"],
    "c6g": ["c6g.medium", "c6g.large", "c6g.xlarge", "c6g.2xlarge", "c6g.4xlarge"],
    "r5": ["r5.large", "r5.xlarge", "r5.2xlarge", "r5.4xlarge",
           "r5.8xlarge", "r5.12xlarge", "r5.16xlarge", "r5.24xlarge"],
    "r6g": ["r6g.medium", "r6g.large", "r6g.xlarge", "r6g.2xlarge", "r6g.4xlarge"],
    "i3": ["i3.large", "i3.xlarge", "i3.2xlarge", "i3.4xlarge", "i3.8xlarge"],
}


def _parse_family(current_type: str) -> tuple[str, str]:
    """
    Parse an instance type into (family, full_type).

    E.g., 'm5.xlarge' → ('m5', 'm5.xlarge')
    E.g., 't3a.medium' → ('t3a', 't3a.medium')
    """
    parts = current_type.split(".")
    if len(parts) >= 2:
        family = parts[0]
        return family, current_type
    return current_type, current_type


def suggest_downsize(current_type: str, steps: int = 1) -> Optional[str]:
    """
    Suggest a smaller instance type within the same family.

    Args:
        current_type: Current instance type (e.g., 'm5.xlarge').
        steps: How many steps to downsize (1 = one tier down).

    Returns:
        The downsized type, or None if already at the smallest tier.
    """
    family, full = _parse_family(current_type)
    tier_list = INSTANCE_TIER_WITHIN_FAMILY.get(family)

    if tier_list is None:
        # Unknown family — can't suggest a downsize
        return None

    try:
        current_idx = tier_list.index(full)
    except ValueError:
        return None

    target_idx = current_idx - steps
    if target_idx < 0:
        # Already at the smallest tier in this family
        return None

    return tier_list[target_idx]


# ═══════════════════════════════════════════════════════════════
#  Cost Estimation
# ═══════════════════════════════════════════════════════════════


def estimate_ec2_savings(
    current_type: str, target_type: str
) -> float:
    """
    Estimate monthly savings from an EC2 instance type change.

    Returns the difference in monthly cost (positive = savings).
    """
    current_hourly = EC2_COST_PER_HOUR.get(current_type, 0.10)
    target_hourly = EC2_COST_PER_HOUR.get(target_type, 0.10)
    return round((current_hourly - target_hourly) * HOURS_PER_MONTH, 2)


def estimate_ebs_savings(
    current_size_gb: int,
    target_size_gb: int,
    volume_type: str = "gp3",
) -> float:
    """
    Estimate monthly savings from EBS volume size reduction.
    """
    cost_per_gb = EBS_COST_PER_GB_MONTH.get(volume_type, 0.08)
    savings = (current_size_gb - target_size_gb) * cost_per_gb
    return round(max(savings, 0), 2)


# ═══════════════════════════════════════════════════════════════
#  Terraform State Parsing
# ═══════════════════════════════════════════════════════════════


def find_resource_in_state(
    state: TerraformState,
    resource_address: str,
) -> Optional[TerraformResourceInstance]:
    """
    Find a specific resource instance in Terraform state by address.

    Args:
        state: Parsed Terraform state dict (version 4 format).
        resource_address: Full address (e.g., 'aws_instance.web[0]').

    Returns:
        The resource instance dict, or None if not found.
    """
    # Normalize: strip index for lookup
    base_address = resource_address.split("[")[0]

    for resource in state.get("resources", []):
        if resource.get("type") == "aws_instance" and resource.get("address", "").startswith(base_address):
            instances = resource.get("instances", [])
            # Match by full address including index
            for inst in instances:
                idx = inst.get("index_key")
                indexed_address = (
                    f"{base_address}[{idx}]" if idx is not None else base_address
                )
                if indexed_address == resource_address or resource.get("address") == resource_address:
                    return inst

            # Fallback: return first instance if no index match
            if instances:
                return instances[0]

        elif resource.get("address") == resource_address or (
            resource.get("type") in ("aws_instance", "aws_ebs_volume", "aws_db_instance")
            and resource.get("address", "") in resource_address
        ):
            instances = resource.get("instances", [])
            if instances:
                return instances[0]

    return None


def find_resources_by_type(
    state: TerraformState,
    resource_type: str,
) -> list[dict]:
    """
    Find all resources of a given type in the Terraform state.

    Args:
        state: Parsed Terraform state dict.
        resource_type: Terraform resource type (e.g., 'aws_instance').

    Returns:
        List of resource entries from the state's resources array.
    """
    return [
        r for r in state.get("resources", [])
        if r.get("type") == resource_type
    ]


# ═══════════════════════════════════════════════════════════════
#  Proposal Generation
# ═══════════════════════════════════════════════════════════════


def generate_ec2_downsize_proposal(
    resource_address: str,
    resource_id: str,
    state: TerraformState,
    target_type: Optional[str] = None,
) -> Optional[IaCProposal]:
    """
    Generate a proposal to downsize an EC2 instance.

    If target_type is None, automatically suggests one step down.

    Args:
        resource_address: Terraform address (e.g., 'aws_instance.web[0]').
        resource_id: AWS ARN of the resource.
        state: Current Terraform state.
        target_type: Optional explicit target type.

    Returns:
        An IaCProposal or None if downsizing isn't possible.
    """
    instance = find_resource_in_state(state, resource_address)
    if instance is None:
        logger.warning(f"Resource {resource_address} not found in state")
        return None

    attributes = instance.get("attributes", {})
    current_type = attributes.get("instance_type", "")

    if not current_type:
        logger.warning(f"No instance_type found for {resource_address}")
        return None

    # Determine target type
    if target_type is None:
        target_type = suggest_downsize(current_type, steps=1)
        if target_type is None:
            logger.info(
                f"Cannot downsize {current_type} — already at smallest tier"
            )
            return None

    if target_type == current_type:
        logger.info(f"Target type same as current for {resource_address}")
        return None

    # Build the change
    change = ResourceChange(
        field="instance_type",
        old_value=current_type,
        new_value=target_type,
        change_category="modification",
    )

    # Snapshot current config
    current_config = dict(attributes)
    target_config = dict(attributes)
    target_config["instance_type"] = target_type

    # Cost estimate
    savings = estimate_ec2_savings(current_type, target_type)

    # HCL diff
    hcl_diff = f'resource "{resource_address}" {{\n  instance_type: "{current_type}" → "{target_type}"\n}}'

    # Risk factors
    risk_factors = []

    # Detect aggressive downsizes (more than 2 tiers down)
    source_family, _ = _parse_family(current_type)
    target_family, _ = _parse_family(target_type)

    if current_type != target_type:
        tier_list = INSTANCE_TIER_WITHIN_FAMILY.get(source_family, [])
        if tier_list:
            try:
                current_idx = tier_list.index(current_type)
                target_idx = tier_list.index(target_type)
                tiers_dropped = current_idx - target_idx
                if tiers_dropped >= 3:
                    risk_factors.append(
                        f"Aggressive downsize: dropping {tiers_dropped} tiers from "
                        f"{current_type} to {target_type} — verify workload capacity"
                    )
            except ValueError:
                pass

    if source_family != target_family:
        risk_factors.append(
            f"Cross-family downsize ({source_family} → {target_family}) may have "
            f"different performance characteristics"
        )

    if _is_in_asg(instance):
        risk_factors.append(
            "Resource is part of an Auto Scaling Group — "
            "consider updating launch template instead"
        )
    if savings > 500:
        risk_factors.append(
            "Large savings suggest significant resource change — "
            "verify workload compatibility"
        )

    return IaCProposal(
        resource_id=resource_id,
        resource_type=ResourceType.EC2_INSTANCE,
        terraform_resource_address=resource_address,
        change_type=ChangeType.RESIZE,
        changes=[change],
        current_config=current_config,
        target_config=target_config,
        hcl_diff=hcl_diff,
        estimated_monthly_savings=savings,
        requires_recreation=False,
        risk_factors=risk_factors,
    )


def generate_ebs_modify_proposal(
    resource_address: str,
    resource_id: str,
    state: TerraformState,
    target_size_gb: Optional[int] = None,
    target_volume_type: Optional[str] = None,
) -> Optional[IaCProposal]:
    """
    Generate a proposal to modify an EBS volume.

    Args:
        resource_address: Terraform address (e.g., 'aws_ebs_volume.data[0]').
        resource_id: AWS ARN of the volume.
        state: Current Terraform state.
        target_size_gb: Optional target size in GB.
        target_volume_type: Optional target volume type (e.g., 'gp3').

    Returns:
        An IaCProposal or None if modification isn't possible.
    """
    volume = find_resource_in_state(state, resource_address)
    if volume is None:
        logger.warning(f"Volume {resource_address} not found in state")
        return None

    attributes = volume.get("attributes", {})
    current_size = attributes.get("size", 0)
    current_type = attributes.get("type", "gp3")

    changes: list[ResourceChange] = []
    current_config = dict(attributes)
    target_config = dict(attributes)

    if target_size_gb is not None and target_size_gb < current_size:
        changes.append(ResourceChange(
            field="size",
            old_value=current_size,
            new_value=target_size_gb,
            change_category="modification",
        ))
        target_config["size"] = target_size_gb

    if target_volume_type is not None and target_volume_type != current_type:
        changes.append(ResourceChange(
            field="type",
            old_value=current_type,
            new_value=target_volume_type,
            change_category="modification",
        ))
        target_config["type"] = target_volume_type

    if not changes:
        logger.info(f"No changes needed for {resource_address}")
        return None

    # Estimate savings
    size_savings = estimate_ebs_savings(
        current_size,
        target_size_gb if target_size_gb is not None else current_size,
        current_type,
    )

    # Build HCL diff
    diff_lines = [f'resource "{resource_address}" {{']
    for change in changes:
        diff_lines.append(
            f'  {change.field}: "{change.old_value}" → "{change.new_value}"'
        )
    diff_lines.append("}")
    hcl_diff = "\n".join(diff_lines)

    risk_factors = []
    if target_size_gb is not None and target_size_gb < current_size:
        risk_factors.append(
            "Shrinking an EBS volume may require filesystem resizing on the OS"
        )

    return IaCProposal(
        resource_id=resource_id,
        resource_type=ResourceType.EBS_VOLUME,
        terraform_resource_address=resource_address,
        change_type=ChangeType.MODIFY,
        changes=changes,
        current_config=current_config,
        target_config=target_config,
        hcl_diff=hcl_diff,
        estimated_monthly_savings=size_savings,
        requires_recreation=False,
        risk_factors=risk_factors,
    )


# ═══════════════════════════════════════════════════════════════
#  High-Level API
# ═══════════════════════════════════════════════════════════════


def generate_proposals(
    state: TerraformState,
    resource_analyses: list[dict],
) -> list[IaCProposal]:
    """
    Generate IaC proposals for multiple resource analyses.

    Each analysis dict contains:
      - resource_id: AWS ARN
      - resource_address: Terraform address
      - resource_type: 'ec2_instance' or 'ebs_volume'
      - target_type: Optional explicit target (for EC2)
      - target_size_gb: Optional target size (for EBS)
      - target_volume_type: Optional target type (for EBS)

    Returns a list of IaCProposal objects.
    """
    proposals: list[IaCProposal] = []

    for analysis in resource_analyses:
        resource_type = analysis.get("resource_type", "")
        resource_address = analysis.get("resource_address", "")
        resource_id = analysis.get("resource_id", "")

        try:
            if resource_type == "ec2_instance":
                proposal = generate_ec2_downsize_proposal(
                    resource_address=resource_address,
                    resource_id=resource_id,
                    state=state,
                    target_type=analysis.get("target_type"),
                )
                if proposal:
                    proposals.append(proposal)

            elif resource_type == "ebs_volume":
                proposal = generate_ebs_modify_proposal(
                    resource_address=resource_address,
                    resource_id=resource_id,
                    state=state,
                    target_size_gb=analysis.get("target_size_gb"),
                    target_volume_type=analysis.get("target_volume_type"),
                )
                if proposal:
                    proposals.append(proposal)

            else:
                logger.warning(f"Unsupported resource type: {resource_type}")

        except Exception as e:
            logger.error(
                f"Failed to generate proposal for {resource_address}: {e}",
                exc_info=True,
            )

    return proposals


# ═══════════════════════════════════════════════════════════════
#  Helpers
# ═══════════════════════════════════════════════════════════════


def _is_in_asg(instance: TerraformResourceInstance) -> bool:
    """Check if an EC2 instance resource is part of an ASG."""
    attributes = instance.get("attributes", {})
    # ASG membership is indicated by the aws:autoscaling:groupName tag
    tags = attributes.get("tags", {})
    if isinstance(tags, dict):
        for key in ("aws:autoscaling:groupName", "aws:autoscaling:groupname"):
            if key in tags:
                return True
    return False
