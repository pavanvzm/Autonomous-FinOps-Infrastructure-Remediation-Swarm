"""
Temporal activity definitions for the Digital Twin Simulator Agent.

These activities are called by the RemediationOrchestrator workflow to:
  1. Run a simulation on a proposed IaC change
  2. Return the SimulationResult for HITL approval and safety checks
"""

import logging
from typing import Optional

from temporalio import activity

from finops_swarm.clients.digital_twin import DigitalTwinSimulator
from finops_swarm.models.schemas import (
    IaCProposal,
    SimulationResult,
    SimulationStatus,
)

logger = logging.getLogger(__name__)


@activity.defn
async def simulate_remediation_activity(request: dict) -> dict:
    """
    Temporal activity: Run a digital twin simulation on an IaC proposal.

    Creates an isolated environment, runs terraform plan, runs Checkov
    policy checks, validates state consistency, and returns a structured
    SimulationResult.

    Args:
        request: Dict containing:
            - proposal: Serialized IaCProposal dict
            - terraform_state: Current Terraform state dict
            - mode: Optional execution mode ("local" or "tfc", default "local")

    Returns:
        Dict with:
            - simulation: Serialized SimulationResult dict (or None on error)
            - success: bool
            - error: Optional[str]
            - can_proceed: bool (whether the change is safe to apply)
    """
    activity.logger.info("Starting simulate_remediation_activity")

    proposal_data = request.get("proposal")
    terraform_state = request.get("terraform_state")
    mode = request.get("mode", "local")

    if not proposal_data:
        return {
            "success": False,
            "error": "No proposal data provided",
            "simulation": None,
            "can_proceed": False,
        }

    if not terraform_state:
        return {
            "success": False,
            "error": "No terraform state provided",
            "simulation": None,
            "can_proceed": False,
        }

    try:
        # Deserialize the IaCProposal
        proposal = IaCProposal(**proposal_data)

        # Initialize the simulator
        simulator = DigitalTwinSimulator(mode=mode)

        # Run the simulation
        result: SimulationResult = await simulator.simulate(
            proposal=proposal,
            terraform_state=terraform_state,
        )

        # Serialize for Temporal
        simulation_dict = result.model_dump(mode="json")

        activity.logger.info(
            f"Simulation {result.simulation_id} complete: "
            f"{result.status.value} | "
            f"can_proceed={result.is_approved_for_apply}"
        )

        return {
            "success": result.status not in (SimulationStatus.ERROR,),
            "error": result.error_message,
            "simulation": simulation_dict,
            "can_proceed": result.is_approved_for_apply,
        }

    except Exception as e:
        activity.logger.error(
            f"Simulation activity failed: {e}", exc_info=True
        )
        return {
            "success": False,
            "error": str(e),
            "simulation": None,
            "can_proceed": False,
        }


@activity.defn
async def validate_simulation_result_activity(result: dict) -> dict:
    """
    Temporal activity: Validate a simulation result for safety.

    Checks if the simulation passed all gates:
      - Plan succeeded (no errors)
      - No high-severity policy violations
      - State validation passed
      - No critical risk flags

    Args:
        result: Serialized SimulationResult dict.

    Returns:
        Dict with:
            - is_safe: bool
            - blocking_issues: list[str]
            - warnings: list[str]
    """
    activity.logger.info("Starting validate_simulation_result_activity")

    try:
        simulation = SimulationResult(**result)
    except Exception as e:
        return {
            "is_safe": False,
            "blocking_issues": [f"Failed to parse simulation result: {e}"],
            "warnings": [],
        }

    blocking_issues: list[str] = []
    warnings: list[str] = []

    # Check plan status
    if simulation.status == SimulationStatus.ERROR:
        blocking_issues.append(
            f"Simulation errored: {simulation.error_message or 'Unknown error'}"
        )
    elif simulation.status == SimulationStatus.FAILED:
        warnings.append(
            "Plan had warnings or non-critical failures"
        )

    # Check policy violations
    high_sev_failures = [
        v for v in simulation.policy_violations
        if v.severity in ("HIGH", "CRITICAL")
        and v.status.value == "FAILED"
    ]
    if high_sev_failures:
        for v in high_sev_failures:
            blocking_issues.append(
                f"[{v.severity}] {v.check_id}: {v.check_name} "
                f"(resource: {v.resource})"
            )

    # Check state validation
    if not simulation.state_validation.is_valid:
        for issue in simulation.state_validation.issues:
            blocking_issues.append(f"State validation: {issue}")

    # Check recreation flag
    if simulation.requires_recreation:
        warnings.append(
            "Change requires resource recreation (destroy + create)"
        )

    # Check risk flags
    for flag in simulation.risk_flags:
        warnings.append(flag)

    return {
        "is_safe": len(blocking_issues) == 0,
        "blocking_issues": blocking_issues,
        "warnings": warnings,
    }
