"""
Temporal activity definitions for the IaC Refactoring Agent.

These activities are called by the RemediationOrchestrator workflow to:
  1. Read the Terraform state for a given resource
  2. Compute the optimal resize/modification
  3. Generate IaCProposal objects with HCL diffs
"""

import logging
from typing import Optional

from temporalio import activity

from finops_swarm.clients.iac_refactorer import (
    generate_ec2_downsize_proposal,
    generate_ebs_modify_proposal,
    estimate_ec2_savings,
    find_resource_in_state,
    suggest_downsize,
)
from finops_swarm.models.schemas import (
    IaCProposal,
    TerraformState,
)

logger = logging.getLogger(__name__)


@activity.defn
async def generate_iac_activity(proposal_request: dict) -> dict:
    """
    Temporal activity: Generate an IaC proposal for a remediation.

    Reads the current Terraform state, determines the optimal resize,
    and returns a structured IaCProposal.

    Args:
        proposal_request: Dict containing:
            - resource_id: AWS ARN of the resource
            - resource_type: Type of resource (ec2_instance, ebs_volume, etc.)
            - terraform_resource_address: Terraform resource address
            - terraform_state: Current Terraform state dict (version 4)
            - target_type: Optional explicit target instance type (for EC2)
            - target_size_gb: Optional target size in GB (for EBS)
            - anomaly_category: Category of anomaly driving this proposal

    Returns:
        Dict with:
            - proposal: Serialized IaCProposal (or None if not possible)
            - success: bool
            - error: Optional[str]
    """
    activity.logger.info(
        f"Generating IaC proposal for "
        f"{proposal_request.get('terraform_resource_address', 'unknown')}"
    )

    resource_type = proposal_request.get("resource_type", "")
    resource_address = proposal_request.get("terraform_resource_address", "")
    resource_id = proposal_request.get("resource_id", "")
    terraform_state: Optional[dict] = proposal_request.get("terraform_state")

    if not terraform_state:
        return {
            "success": False,
            "error": "No Terraform state provided",
            "proposal": None,
        }

    if not resource_address:
        return {
            "success": False,
            "error": "No resource address provided",
            "proposal": None,
        }

    try:
        if resource_type == "ec2_instance":
            proposal = generate_ec2_downsize_proposal(
                resource_address=resource_address,
                resource_id=resource_id,
                state=terraform_state,
                target_type=proposal_request.get("target_type"),
            )
        elif resource_type == "ebs_volume":
            proposal = generate_ebs_modify_proposal(
                resource_address=resource_address,
                resource_id=resource_id,
                state=terraform_state,
                target_size_gb=proposal_request.get("target_size_gb"),
                target_volume_type=proposal_request.get("target_volume_type"),
            )
        else:
            return {
                "success": False,
                "error": f"Unsupported resource type: {resource_type}",
                "proposal": None,
            }

        if proposal is None:
            return {
                "success": True,
                "error": "No viable proposal could be generated",
                "proposal": None,
            }

        # Serialize proposal for Temporal
        proposal_dict = proposal.model_dump(mode="json")
        activity.logger.info(
            f"Generated proposal for {resource_address}: "
            f"{proposal.change_type.value} "
            f"saving ${proposal.estimated_monthly_savings:.2f}/mo"
        )
        return {
            "success": True,
            "error": None,
            "proposal": proposal_dict,
        }

    except Exception as e:
        activity.logger.error(f"Failed to generate proposal: {e}", exc_info=True)
        return {
            "success": False,
            "error": str(e),
            "proposal": None,
        }
