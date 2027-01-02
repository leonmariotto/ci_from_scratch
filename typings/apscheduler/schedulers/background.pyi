"""APScheduler 3.x has no bundled types. Only the API used by deadlines is declared."""

from collections.abc import Callable
from datetime import tzinfo
from typing import Literal

class BackgroundScheduler:
    def __init__(self, *, timezone: tzinfo) -> None: ...
    def add_job(
        self,
        func: Callable[[], None],
        trigger: Literal["interval"],
        *,
        seconds: float,
        id: str,
        max_instances: int,
        coalesce: bool,
    ) -> object: ...
    @property
    def running(self) -> bool: ...
    def start(self) -> None: ...
    def shutdown(self, *, wait: bool = True) -> None: ...
