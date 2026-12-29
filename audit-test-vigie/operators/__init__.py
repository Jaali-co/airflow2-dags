"""Project operators — prefer shared helpers from instance _shared."""
import sys
from pathlib import Path

_SHARED = Path(__file__).resolve().parents[2] / "_shared"
if _SHARED.exists() and str(_SHARED) not in sys.path:
    sys.path.insert(0, str(_SHARED))
