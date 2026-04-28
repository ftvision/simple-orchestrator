"""
shared.py — constants and utilities used by both the daemon and the CLI.

Keeping these in one place means the socket path can never drift between
the two sides, and the ID format is defined exactly once.
"""

import uuid
from enum import Enum

# The Unix domain socket the daemon binds to.
# Both sides must agree on this path — it's the only "address" in the system.
SOCKET_PATH = "/tmp/orchestrator.sock"


class State(str, Enum):
    """
    Container lifecycle states, mirroring Docker's state machine.

    Transitions (enforced by the daemon on each API call):
        CREATED  -> RUNNING   (start)
        RUNNING  -> EXITED    (stop, or process dies on its own)
        RUNNING  -> PAUSED    (pause)
        PAUSED   -> RUNNING   (unpause)
        EXITED   -> RUNNING   (start again)
        EXITED   -> <removed> (rm)

    # TODO Phase 2: add PAUSED transitions once SIGSTOP/SIGCONT are implemented
    # TODO Phase 2: add DEAD state for containers that fail to remove cleanly
    """

    CREATED = "created"
    RUNNING = "running"
    PAUSED  = "paused"
    EXITED  = "exited"
    DEAD    = "dead"


def generate_id() -> str:
    """
    Produce a 12-character hex container ID.

    Docker uses the first 12 chars of a SHA-256 image digest; we use a random
    UUID instead since we have no image layer to hash.
    """
    return uuid.uuid4().hex[:12]
