"""Settings every server test shares."""

import os

from pswamp_core.cim.grid import SAMPLE_GRID

# The CIM graph the streamer's frames are tied to: the sample grid, in the process, never
# Nordic44 (downloaded, and minutes to stage). A test that wants another sets its own.
os.environ.setdefault("PSWAMP_CIM_PATH", str(SAMPLE_GRID))

# A test's server never freezes the heap: it would freeze the whole test session's, a pause of a
# second or so in tests that wait in real time. ``test_heap_freeze.py`` sets its own.
os.environ.setdefault("PSWAMP_GC_FREEZE_PERIOD", "0")
