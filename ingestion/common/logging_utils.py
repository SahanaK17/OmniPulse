"""Structured JSON logging utilities for OmniPulse."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class JsonFormatter(logging.Formatter):
    """Format log records as single-line JSON objects."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for attr in ("run_id", "batch_id", "stage", "source_system", "metrics"):
            val = getattr(record, attr, None)
            if val is not None:
                payload[attr] = val
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(
    log_dir: Path | None = None,
    level: str = "INFO",
    log_filename: str = "omnipulse.jsonl",
) -> logging.Logger:
    """Configure root OmniPulse logger with console and JSONL file handlers."""
    logger = logging.getLogger("omnipulse")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    logger.handlers.clear()
    logger.propagate = False

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)-8s | %(name)s | %(message)s")
    )
    logger.addHandler(console_handler)

    if log_dir is not None:
        Path(log_dir).mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(Path(log_dir) / log_filename, encoding="utf-8")
        file_handler.setFormatter(JsonFormatter())
        logger.addHandler(file_handler)

    return logger


def get_logger(name: str = "omnipulse") -> logging.Logger:
    """Return a child logger under the `omnipulse` namespace."""
    if name == "omnipulse" or name.startswith("omnipulse."):
        return logging.getLogger(name)
    return logging.getLogger(f"omnipulse.{name}")
