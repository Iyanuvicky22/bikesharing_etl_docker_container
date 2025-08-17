from __future__ import annotations
from pathlib import Path
import logging
from logging.handlers import RotatingFileHandler
import os

DEFAULT_BASE = Path(os.getenv("AIRFLOW_HOME", "/opt/airflow"))
DEFAULT_DIR  = Path(os.getenv("LOG_DIR", DEFAULT_BASE / "logs" / "custom"))


def _build_handler(file_path: Path, level: int) -> logging.Handler:
    file_path.parent.mkdir(parents=True, exist_ok=True)
    h = RotatingFileHandler(file_path, maxBytes=10_000_000, backupCount=5)
    h.setLevel(level)
    h.setFormatter(logging.Formatter(
        "%(asctime)s %(levelname)s %(name)s %(message)s"
    ))
    return h


def get_general_logger() -> logging.Logger:
    """
    General ETL logger: INFO & WARNINGS logs to file.
    """
    logger = logging.getLogger("capstone.general")
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        logger.addHandler(_build_handler(DEFAULT_DIR / "etl_capstone_general.log", logging.INFO))
        sh = logging.StreamHandler()
        sh.setLevel(logging.INFO)
        sh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        logger.addHandler(sh)
        logger.propagate = False
    return logger


def get_stream_logger() -> logging.Logger:
    """
    Stream logger: WARNING to a dedicated file.
    """
    logger = logging.getLogger("capstone.stream")
    if not logger.handlers:
        logger.setLevel(logging.WARNING)
        logger.addHandler(_build_handler(DEFAULT_DIR / "etl_capstone_stream.log", logging.WARNING))
        sh = logging.StreamHandler()
        sh.setLevel(logging.WARNING)
        sh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        logger.addHandler(sh)
        logger.propagate = False
    return logger
