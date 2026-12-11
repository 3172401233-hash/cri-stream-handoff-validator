"""CRI stream handoff validator.

The package is a dependency-free, executable reference laboratory for fencing
CRI exec/attach/port-forward streams across runtime-proxy restarts.
"""

from .engine import HandoffStreamService, OpenRequest, OpenAck
from .limits import MemoryLimits, StreamHandoffError, GenerationFencedError
from .scenarios import run_all_scenarios

__version__ = "1.0.0"

__all__ = [
    "HandoffStreamService",
    "OpenRequest",
    "OpenAck",
    "MemoryLimits",
    "StreamHandoffError",
    "GenerationFencedError",
    "run_all_scenarios",
    "__version__",
]
