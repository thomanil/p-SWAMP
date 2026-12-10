"""The self-running demo (``/?demo=1``): which page drives it, and the known state its rounds start from.

Same public surface as every app package — src/server.py uses nothing else:

  router      the endpoints, mounted under /api/demo
  WS_MESSAGE  the model this app pushes down its socket
  lifespan    a fresh demo for each run of the app; cancels a round being prepared
"""

from .api import lifespan, router
from .model import DemoState

WS_MESSAGE = DemoState

__all__ = ["WS_MESSAGE", "DemoState", "lifespan", "router"]
