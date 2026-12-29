"""Standard logging configuration for the delivery pipeline."""

import logging
import sys


def configure_logging(level: int = logging.INFO) -> logging.Logger:
    """Configure pipeline logging without duplicate handlers."""

    logger = logging.getLogger("delivery_pipeline")
    logger.setLevel(level)
    logger.propagate = False

    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger
