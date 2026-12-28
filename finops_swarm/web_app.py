"""
FastAPI web application for the Autonomous FinOps Remediation Swarm.

Exposes:
  - GET  /health            — liveness / readiness check
  - POST /slack/interactive — Slack interactive component webhook (approval/rejection)

Run with:
  uvicorn finops_swarm.web_app:app --host 0.0.0.0 --port 8000
or via console script:
  finops-web
"""

import logging
import os

from fastapi import FastAPI
import uvicorn

from finops_swarm.webhooks.approval_handler import router as approval_router

logger = logging.getLogger(__name__)


def create_app() -> FastAPI:
    application = FastAPI(
        title="Autonomous FinOps Remediation Swarm",
        description="Slack HITL approval webhook & health API for the FinOps remediation swarm.",
        version="0.1.0",
    )

    @application.get("/health", tags=["ops"])
    async def health() -> dict[str, str]:
        return {"status": "ok", "service": "finops-swarm"}

    application.include_router(approval_router)
    return application


app = create_app()


def cli() -> None:
    """Console script entrypoint for `finops-web`."""
    host = os.getenv("WEB_HOST", "0.0.0.0")
    port = int(os.getenv("WEB_PORT", "8000"))
    uvicorn.run("finops_swarm.web_app:app", host=host, port=port, reload=False)


if __name__ == "__main__":
    cli()
