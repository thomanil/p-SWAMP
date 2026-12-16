# SPDX-License-Identifier: Apache-2.0
# Copyright Contributors to the p-SWAMP Project.

"""``PipelineClosed``, a run's end; ``ModuleStarted``, a module instance's start; and how the
server has a client's run hosted by a run worker (``pswamp_core.run_workers``):

    server → run hosts   RunOpen (the first, then a lease every few seconds), RunClose
    run host → server    RunGone (it does not hold that run), RunHostAlive (every few seconds)

Each is published under the run's key with its run id (``42#1760512345678``), as everything a run
publishes is, except ``RunHostAlive``, which is under the host's name.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import Field

from .data_model import DataModel

__all__ = ["ModuleStarted", "PipelineClosed", "RunClose", "RunGone", "RunHostAlive", "RunOpen"]


class PipelineClosed(DataModel):
    """A run stopped (idle, evicted, shut down). Module hosts drop their
    instances for its key."""

    version: Literal["v1"] = "v1"
    timestamp: datetime
    reason: str = Field(default="stopped", description="idle, capacity or shutdown.")


class ModuleStarted(DataModel):
    """A module host started an instance for a run: its first, or a rebuilt
    one (after a worker restart, or a failure). The run sends it the sticky
    settings it has seen, which a rebuilt instance has lost."""

    version: Literal["v1"] = "v1"
    timestamp: datetime
    module: str = Field(description="The module's name.")


class RunOpen(DataModel):
    """The server asks a run host for a client's run, under the run's key and the run id the
    server gave it. The first builds the run; the rest (``lease``) keep it: a run whose lease
    lapses is stopped, since the server that wanted it is gone."""

    version: Literal["v1"] = "v1"
    timestamp: datetime
    host: str = Field(description="The run host that is to run it (``RunHostAlive.host``).")
    lease: bool = Field(default=False, description="A renewal: the host already runs it.")


class RunClose(DataModel):
    """The server is done with a client's run (idle, evicted, shut down): its host stops it."""

    version: Literal["v1"] = "v1"
    timestamp: datetime
    reason: str = Field(default="stopped", description="idle, capacity or shutdown.")


class RunGone(DataModel):
    """A run host does not run the run the server asked about: it failed to start, or the host
    restarted and lost it. The server's relay of it says so; a reload starts a new one."""

    version: Literal["v1"] = "v1"
    timestamp: datetime
    reason: str = Field(description="Why, for the page.")


class RunHostAlive(DataModel):
    """A run host is up, and how many runs it runs: the server gives a new run to one that is."""

    version: Literal["v1"] = "v1"
    timestamp: datetime
    host: str = Field(description="The host's name: its machine's and its process id.")
    runs: int = Field(description="The runs it runs now.")
