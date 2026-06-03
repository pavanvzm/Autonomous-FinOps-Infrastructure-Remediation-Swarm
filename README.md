# Autonomous FinOps Infrastructure Remediation Swarm
[![Ask DeepWiki](https://devin.ai/assets/askdeepwiki.png)](https://deepwiki.com/pavanvzm/Autonomous-FinOps-Infrastructure-Remediation-Swarm)

This repository contains a production-grade, multi-agent system designed to autonomously monitor cloud infrastructure, identify cost-saving opportunities, generate Infrastructure-as-Code (IaC) fixes, simulate their impact, and safely deploy them with a Human-in-the-Loop (HITL) approval process.

The system leverages a powerful combination of **Temporal.io** for durable orchestration, **LangGraph** for intelligent agent routing, and **Kafka** for a decoupled event-driven architecture.

## Architecture Overview

The swarm is composed of several independent agents that communicate via a Kafka event bus. A Temporal workflow orchestrates the entire remediation lifecycle, ensuring durability, retries, and fault tolerance across all stages.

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
   │                    Kafka Event Bus (Events)                 │
   └─────────────────────────────────────────────────────────────┘
           │
           ▼
   ┌─────────────────────────────────────────────────────────────┐
   │              Temporal.io Workflow Engine                    │
   │              (Durable Orchestration)                        │
   │                                                             │
   │  ┌──────────────────────────────────────────────────────┐   │
   │  │  RemediationOrchestrator Workflow                    │   │
   │  │  ┌──────────┐  ┌─────────┐  ┌───────────┐  ┌─────┐ │   │
   │  │  │ Telemetry│→│ FinOps  │→│ IaC Gen   │→│Sim  │ │   │
   │  │  └──────────┘  └─────────┘  └───────────┘  └──┬──┘ │   │
   │  │                                                │    │   │
   │  │  ┌─────────────────────────────────────────────▼──┐ │   │
   │  │  │        HITL Approval (via Slack Signal)        │ │   │
   │  │  └─────────────────────┬──────────────────────────┘ │   │
   │  │                        ▼                            │   │
   │  │  ┌───────────────────────────────────────────────┐  │   │
   │  │  │  Remediation (Terraform Apply w/ Rollback)   │  │   │
   │  │  └───────────────────────────────────────────────┘  │   │
   │  └──────────────────────────────────────────────────────┘   │
   └─────────────────────────────────────────────────────────────┘
           │
           ▼
   ┌─────────────────────────────────────────────────────────────┐
   │              LangGraph Sub-Orchestration                    │
   │     (Stateful, cyclic retry logic for simulation)           │
   └─────────────────────────────────────────────────────────────┘

```

### Event Flow Walkthrough

1.  **Detection**: The **Telemetry Agent** consumes metrics from CloudWatch, identifies an anomaly (e.g., EC2 instance CPU under 5% for 14 days), and publishes an `AnomalyDetected` event to Kafka.
2.  **Orchestration Start**: A **Temporal Worker** consumes the event and starts a `RemediationOrchestrator` workflow, ensuring idempotency using a resource-specific workflow ID.
3.  **FinOps Analysis**: A **FinOps Strategist** activity calculates the projected cost savings and a risk score for the proposed change.
4.  **IaC Generation**: An **IaC Refactoring Agent** activity reads the live Terraform state, generates a downsized configuration (e.g., `m5.xlarge` -> `m5.large`), and produces a structured IaC proposal.
5.  **Simulation**: A **Digital Twin Simulator** activity runs `terraform plan` in an isolated environment and uses Checkov to scan for policy violations. A **LangGraph** sub-graph handles fallback logic: if simulation fails, it routes back to the IaC agent to try a different fix.
6.  **Human Approval (HITL)**: Upon successful simulation, the workflow sends a detailed approval request to a Slack channel with `Approve` and `Reject` buttons. The workflow then pauses, waiting for a Temporal Signal.
7.  **Execution & Rollback**: On approval, the **Remediation Executor** activity applies the Terraform change. It captures a state snapshot beforehand. If the apply or post-apply verification fails, the **Saga pattern** is employed to automatically roll back to the snapshot, ensuring the infrastructure returns to its original state.

## Key Features

*   **Autonomous Anomaly Detection**: Continuously scans for underutilized or cost-inefficient resources like EC2 instances, EBS volumes, and RDS instances.
*   **Cost & Risk Analysis**: Automatically computes projected monthly/annual savings and a risk score (0.0-1.0) for every proposed change.
*   **Automated IaC Refactoring**: Generates Terraform plans to implement cost-saving changes, such as resizing instances or deleting unattached volumes.
*   **Digital Twin Simulation**: Safely simulates every change with `terraform plan` and runs policy-as-code checks with Checkov before any real-world action.
*   **Human-in-the-Loop (HITL)**: Integrates with Slack for interactive approval cards, allowing engineers to review, approve, or reject changes.
*   **Durable Orchestration**: Uses Temporal.io to manage the long-running remediation process, guaranteeing state is never lost, even during the multi-day HITL waiting period.
*   **Cyclic Agent Logic**: Leverages LangGraph to handle complex, stateful retry loops, such as re-generating and re-simulating IaC if the initial simulation fails.
*   **Production-Grade Safety**: Implements a multi-layered safety model including a resource blacklist, staged rollouts, a circuit breaker, and a robust Terraform state rollback mechanism.

## Safety & Reliability

The system is designed with production safety as a top priority.
*   **Pre-Flight Safety Engine**: Before any action, a rule engine checks for blacklisted resources, production-critical tags, ASG membership, and recent CPU bursts to prevent unsafe modifications.
*   **Terraform Rollback (Saga Pattern)**: Before every `terraform apply`, a snapshot of the current state is stored in S3. If the apply or verification fails, the system automatically restores the snapshot and reconciles the infrastructure, providing a strong atomicity guarantee.
*   **State Lock Escalation**: If the Terraform state is locked during a rollback attempt, the system retries with exponential backoff before escalating to an on-call engineer via PagerDuty.
*   **Circuit Breaker**: A system-wide circuit breaker trips if too many remediation failures occur in a short window, preventing cascading failures.
*   **Hard Mandatory Rules**: Iron-clad rules, such as "Never delete a production database," are enforced and cannot be overridden by HITL approval.

## Getting Started

### Prerequisites

*   Python 3.9+
*   An active Kafka cluster
*   An active Temporal.io cluster
*   AWS credentials configured for your environment
*   A Slack Bot Token and Signing Secret for HITL integration
*   (Optional) A Terraform Cloud/Enterprise token for state management

### Installation

1.  Clone the repository:
    ```bash
    git clone https://github.com/pavanvzm/Autonomous-FinOps-Infrastructure-Remediation-Swarm.git
    cd Autonomous-FinOps-Infrastructure-Remediation-Swarm
    ```

2.  Create and activate a virtual environment:
    ```bash
    python -m venv venv
    source venv/bin/activate
    ```

3.  Install the dependencies:
    ```bash
    pip install -r requirements.txt
    ```

### Configuration

The swarm is configured via environment variables. Create a `.env` file or export the following variables in your shell:

```bash
# AWS
export AWS_REGION="us-east-1"
export AWS_ACCOUNT_ID="123456789012"

# Kafka
export KAFKA_BOOTSTRAP_SERVERS="localhost:9092"
export KAFKA_ANOMALIES_TOPIC="anomalies.detected"

# Temporal
export TEMPORAL_FRONTEND_URL="localhost:7233"
export TEMPORAL_NAMESPACE="finops-swarm"

# Slack
export SLACK_BOT_TOKEN="xoxb-..."
export SLACK_SIGNING_SECRET="..."
export SLACK_APPROVAL_CHANNEL="C0XXXXXXX"

# Terraform Cloud (for state management and rollbacks)
export TFC_USER_TOKEN="..."
export TF_STATE_SNAPSHOT_BUCKET="your-tf-snapshots-s3-bucket"

# PagerDuty (for rollback escalation)
export PD_ROUTING_KEY="..."
```

## Running the Swarm

The core of the swarm is the Temporal worker, which listens for tasks on a specific task queue and executes workflows and activities.

1.  **Start the Temporal Worker**:
    This single process hosts all the workflow and activity logic for the different agents.
    ```bash
    python -m finops_swarm.worker
    ```
    The worker will connect to your Temporal cluster and begin polling for tasks on the `finops-remediation-queue`.

2.  **Start the Anomaly Ingestion**:
    The system is triggered by events on the Kafka bus. You can start the anomaly detection consumer to begin scanning your infrastructure.
    ```bash
    # (In a separate terminal)
    # The Kafka consumer logic is embedded in the detection agent.
    # To run a full scan cycle and publish events:
    python -m finops_swarm.kafka.consumer
    ```

3.  **Start the Slack Webhook Handler**:
    To handle interactive button clicks from Slack, run the FastAPI webhook server.
    ```bash
    # (In a separate terminal)
    # You will need to install FastAPI and Uvicorn: pip install fastapi uvicorn
    # Assuming the main app is defined in finops_swarm/web_app.py:
    uvicorn finops_swarm.web_app:app --host 0.0.0.0 --port 8000
    ```
    You must expose this endpoint publicly (e.g., via ngrok) and configure it in your Slack App's "Interactivity & Shortcuts" settings.

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.
