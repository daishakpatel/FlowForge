"""Per-investigation tool budgets (task 06.04; FR-AI-05): tool calls, evidence bytes, wall time.

One Budget per investigation. Once any limit is spent the budget is exhausted and every further
call is refused with a budget_exceeded result, so the graph (06.05) moves on with the evidence it
has and reports the rest as missing.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass, field

from aiops.core.config import Settings

MAX_TOOL_CALLS = 12
MAX_EVIDENCE_BYTES = 256 * 1024
MAX_WALL_S = 120.0


@dataclass
class Budget:
    """The limits of one investigation and what it has used. Not thread-safe: one investigation
    runs on one event loop, and begin_call counts a call before it is awaited."""

    max_tool_calls: int = MAX_TOOL_CALLS
    max_evidence_bytes: int = MAX_EVIDENCE_BYTES
    max_wall_s: float = MAX_WALL_S
    clock: Callable[[], float] = time.monotonic
    calls: int = field(default=0, init=False)
    bytes_used: int = field(default=0, init=False)
    exhausted: bool = field(default=False, init=False)
    _start: float = field(default=0.0, init=False, repr=False)

    def __post_init__(self) -> None:
        self._start = self.clock()

    @classmethod
    def from_settings(cls, s: Settings) -> "Budget":
        return cls(max_tool_calls=s.max_tool_calls)

    def remaining_s(self) -> float:
        return max(0.0, self.max_wall_s - (self.clock() - self._start))

    def remaining_bytes(self) -> int:
        return max(0, self.max_evidence_bytes - self.bytes_used)

    def begin_call(self) -> str | None:
        """Counts a call and returns None, or returns why no call may be made (and then the
        budget is exhausted for good)."""
        if self.calls >= self.max_tool_calls:
            reason = f"the budget of {self.max_tool_calls} tool calls is spent"
        elif self.remaining_s() <= 0:
            reason = f"the {self.max_wall_s:g} s investigation time budget is spent"
        elif self.remaining_bytes() <= 0:
            reason = f"the budget of {self.max_evidence_bytes} evidence bytes is spent"
        else:
            self.calls += 1
            return None
        self.exhausted = True
        return reason

    def spend(self, nbytes: int) -> None:
        """Records evidence bytes a call returned."""
        self.bytes_used += nbytes
        if self.remaining_bytes() <= 0:
            self.exhausted = True
