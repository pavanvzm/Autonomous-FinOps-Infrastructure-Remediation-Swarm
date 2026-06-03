"""
Configuration for the FinOps Swarm Telemetry & Anomaly Agent.

All configuration is loaded from environment variables with sensible
defaults for local development. In production, these should be set
via AWS Secrets Manager, Vault, or Kubernetes secrets.
"""

import os
from dataclasses import dataclass, field
from typing import Optional


@dataclass(frozen=True)
class CloudWatchConfig:
    """CloudWatch metric fetching configuration."""

    # Default metric collection window (look back period for detection)
    default_lookback_days: int = int(os.getenv("CW_LOOKBACK_DAYS", "14"))
    # Resolution in seconds (300 = 5 minutes)
    default_period_seconds: int = int(os.getenv("CW_PERIOD_SECONDS", "300"))
    # Region for CloudWatch API calls
    region: str = os.getenv("AWS_REGION", "us-east-1")
    # Max number of EC2 instances to evaluate per scan cycle
    max_instances_per_scan: int = int(os.getenv("CW_MAX_INSTANCES", "500"))


@dataclass(frozen=True)
class ComputeOptimizerConfig:
    """AWS Compute Optimizer integration configuration."""

    # Whether to enable Compute Optimizer lookups
    enabled: bool = os.getenv("COMPUTE_OPTIMIZER_ENABLED", "true").lower() == "true"
    # Max results per API call
    max_results: int = int(os.getenv("COMPUTE_OPTIMIZER_MAX_RESULTS", "50"))


@dataclass(frozen=True)
class KafkaConfig:
    """Kafka producer/consumer configuration."""

    # Kafka broker addresses (comma-separated)
    bootstrap_servers: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )
    # Topic for publishing anomaly events
    anomalies_topic: str = os.getenv("KAFKA_ANOMALIES_TOPIC", "anomalies.detected")
    # DLQ topic for failed messages
    dlq_topic: str = os.getenv("KAFKA_DLQ_TOPIC", "anomalies.detected.dlq")
    # Consumer group ID for the telemetry agent
    consumer_group_id: str = os.getenv(
        "KAFKA_CONSUMER_GROUP", "finops-telemetry-agent"
    )
    # Whether to use Confluent Schema Registry
    schema_registry_url: Optional[str] = os.getenv("SCHEMA_REGISTRY_URL") or None


@dataclass(frozen=True)
class DetectionConfig:
    """Anomaly detection thresholds and rules."""

    # CPU: % threshold below which an instance is considered underutilized
    cpu_underutilized_threshold: float = float(
        os.getenv("DETECTION_CPU_THRESHOLD", "5.0")
    )
    # CPU: how many days the metric must be below threshold
    cpu_violation_days: int = int(os.getenv("DETECTION_CPU_DAYS", "14"))
    # CPU: max peak % in last 24h to still be safe to downsize
    cpu_recent_peak_max: float = float(
        os.getenv("DETECTION_CPU_RECENT_PEAK", "50.0")
    )
    # EBS: volume statuses considered "unattached"
    ebs_unattached_statuses: tuple = ("available",)
    # RDS: idle threshold in connections per minute
    rds_idle_connections_threshold: int = int(
        os.getenv("DETECTION_RDS_CONNECTIONS", "5")
    )
    # RDS: idle detection lookback days
    rds_idle_lookback_days: int = int(
        os.getenv("DETECTION_RDS_IDLE_DAYS", "7")
    )


@dataclass(frozen=True)
class SlackConfig:
    """Slack integration configuration."""

    bot_token: str = os.getenv("SLACK_BOT_TOKEN", "")
    signing_secret: str = os.getenv("SLACK_SIGNING_SECRET", "")
    app_token: str = os.getenv("SLACK_APP_TOKEN", "")
    # Default channel to send approval requests to
    approval_channel_id: str = os.getenv(
        "SLACK_APPROVAL_CHANNEL", "C00000000"
    )
    # Temporal frontend URL for signal dispatch
    temporal_frontend_url: str = os.getenv(
        "TEMPORAL_FRONTEND_URL", "localhost:7233"
    )
    # Temporal namespace
    temporal_namespace: str = os.getenv(
        "TEMPORAL_NAMESPACE", "finops-swarm"
    )
    # Webhook path for interactive callbacks
    webhook_path: str = os.getenv(
        "SLACK_WEBHOOK_PATH", "/slack/interactive"
    )
    # Whether to use Socket Mode vs HTTP
    use_socket_mode: bool = (
        os.getenv("SLACK_USE_SOCKET_MODE", "false").lower() == "true"
    )


@dataclass(frozen=True)
class AppConfig:
    """Top-level application configuration."""

    cloudwatch: CloudWatchConfig = field(default_factory=CloudWatchConfig)
    compute_optimizer: ComputeOptimizerConfig = field(
        default_factory=ComputeOptimizerConfig
    )
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    detection: DetectionConfig = field(default_factory=DetectionConfig)
    slack: SlackConfig = field(default_factory=SlackConfig)
    # Environment label (dev, staging, production)
    environment: str = os.getenv("ENVIRONMENT", "development")
    # Log level
    log_level: str = os.getenv("LOG_LEVEL", "INFO")

    @classmethod
    def load(cls) -> "AppConfig":
        """Load configuration from environment variables."""
        return cls()


# Global singleton
config: AppConfig = AppConfig.load()
