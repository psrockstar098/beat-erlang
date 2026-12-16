"""Compat alias: implementation lives in beat_protocol (one file,
ordered name). `import beat_v2` keeps working."""
from beat_protocol import *  # noqa: F401,F403
from beat_protocol import __all__  # noqa: F401
import beat_protocol as _bp
import sys as _sys
_sys.modules[__name__] = _bp
