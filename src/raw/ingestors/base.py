from abc import ABC, abstractmethod


class IngestionError(Exception):
    """Raised when one or more targets failed during a run.

    Targets are isolated from each other, so a run keeps going after a
    failure. This is raised at the end so the caller can exit non-zero
    and the orchestrator can retry the layer.
    """


class BaseIngestor(ABC):
    @abstractmethod
    def run(self) -> None: ...
