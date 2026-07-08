# =====================================================================
# Customer Segmentation — Shared: Pipeline Logger
# =====================================================================
# Structured JSON logger used by all pipeline scripts.
# Replaces bare print() calls with level-stamped, machine-parseable output.
# =====================================================================

import logging
import json
import sys
from datetime import datetime, timezone


class PipelineLogger:
    """
    Structured logger that emits JSON-formatted log lines.
    Each line includes: timestamp, level, module, run_id, and message.

    Usage:
        logger = PipelineLogger(module="silver_pipeline", run_id=run_id)
        logger.info("Table written successfully", table="silver.customers", rows=5000)
        logger.error("Ingestion failed", table="orders", error=str(e))
    """

    def __init__(self, module: str, run_id: str = "unknown"):
        self.module = module
        self.run_id = run_id
        self._logger = logging.getLogger(module)
        if not self._logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(logging.Formatter("%(message)s"))
            self._logger.addHandler(handler)
        self._logger.setLevel(logging.DEBUG)

    def _format(self, level: str, message: str, **kwargs) -> str:
        payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": level,
            "module": self.module,
            "run_id": self.run_id,
            "message": message,
        }
        payload.update(kwargs)
        return json.dumps(payload)

    def info(self, message: str, **kwargs):
        self._logger.info(self._format("INFO", message, **kwargs))

    def warn(self, message: str, **kwargs):
        self._logger.warning(self._format("WARN", message, **kwargs))

    def error(self, message: str, **kwargs):
        self._logger.error(self._format("ERROR", message, **kwargs))

    def debug(self, message: str, **kwargs):
        self._logger.debug(self._format("DEBUG", message, **kwargs))

    def success(self, message: str, **kwargs):
        self._logger.info(self._format("SUCCESS", message, **kwargs))
