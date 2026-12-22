"""Provedores plugáveis de agente (CLI local `agy` ou API HTTP compatível com OpenAI)."""

from job_autopilot.agent.provider import (
    AgentProvider,
    AgentReply,
    AgyCliProvider,
    HttpAgentProvider,
    build_agent_provider,
)

__all__ = [
    "AgentProvider",
    "AgentReply",
    "AgyCliProvider",
    "HttpAgentProvider",
    "build_agent_provider",
]
