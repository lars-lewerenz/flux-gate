from typing import Protocol

from flux_gate.models.events import TelemetryEvent


class Sink(Protocol):
    async def write(self, event: TelemetryEvent) -> bool:
        """Persist an event. Returns True if newly inserted, False if duplicate."""
        ...

    async def close(self) -> None:
        """Release sink resources."""
        ...
