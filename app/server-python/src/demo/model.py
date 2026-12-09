"""The demo's messages: the command that starts a round, and the state every demo page follows."""

from typing import Literal

from pydantic import BaseModel, Field

DemoPhase = Literal["idle", "preparing", "ready"]


class DemoStartBody(BaseModel):
    driver: str = Field(
        min_length=1,
        max_length=64,
        description="The page load that starts the round: an id it made up. The latest to start drives the demo.",
    )
    round: str = Field(
        min_length=1,
        max_length=64,
        description="This round: an id the page made up, which the state names until the next start.",
    )


class DemoState(BaseModel):
    """Which page drives the demo, and whether its round may begin."""

    type: Literal["state"] = "state"
    driver: str | None = Field(description="The page load driving the demo; none before the first start.")
    round: str | None = Field(description="The round being prepared or played; none before the first start.")
    phase: DemoPhase = Field(
        description="idle: nothing started yet. preparing: the grid was reset and is settling. "
        "ready: the history is cleared, and the driver's round may begin."
    )
    since: float | None = Field(description="When this phase began, in seconds since the epoch.")
