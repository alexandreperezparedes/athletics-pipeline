from abc import ABC, abstractmethod
from typing import Any
from loguru import logger


class SourceConnector(ABC):
    """
    Abstract base for source connectors.

    Implementations must return data from `run()`. File-based connectors
    return a Spark DataFrame; API-based connectors return their native format
    (e.g. ``List[Dict]``).
    """

    def __init__(self):
        logger.info(f"Initializing connector: {self.__class__.__name__}.")

    @abstractmethod
    def run(self, source: str, **kwargs) -> Any:
        """Read data from *source* and return it in the connector's native format."""
        pass
