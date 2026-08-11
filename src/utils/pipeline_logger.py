"""Small logging wrapper used by pipeline executors."""

from __future__ import annotations

import logging


class PipelineLogger:
    """Structured logger with a small framework-facing API."""

    def __init__(self, name: str) -> None:
        """Initialize logger."""
        self.logger = logging.getLogger(name)
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s - %(message)s"))
            self.logger.addHandler(handler)
        self.logger.setLevel(logging.INFO)

    def info(self, message: str) -> None:
        """Log an informational message."""
        self.logger.info(message)

    def error(self, message: str) -> None:
        """Log an error message."""
        self.logger.error(message)

