import os
import uuid
from enum import Enum

# Override via ORCHESTRATOR_SOCKET env var to avoid clashing with the stdlib version
# during development.
SOCKET_PATH = os.environ.get("ORCHESTRATOR_SOCKET", "/tmp/orchestrator.sock")


class State(str, Enum):
    CREATED = "created"
    RUNNING = "running"
    PAUSED  = "paused"
    EXITED  = "exited"


def generate_id() -> str:
    return uuid.uuid4().hex[:12]
