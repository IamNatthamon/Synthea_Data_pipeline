from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from typing import Any


@dataclass
class AgentTask:
    task_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    task_type: str = ""
    inputs: dict[str, Any] = field(default_factory=dict)
    context: dict[str, Any] = field(default_factory=dict)
    parent_task_id: str | None = None


@dataclass
class AgentResult:
    task_id: str = ""
    agent_name: str = ""
    outputs: dict[str, Any] = field(default_factory=dict)
    evidence: list[Any] = field(default_factory=list)
    confidence: float = 0.0
    next_tasks: list[AgentTask] = field(default_factory=list)
    status: str = "success"   # success | partial | failed
    error_message: str | None = None
