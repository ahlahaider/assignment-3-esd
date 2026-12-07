# json_logging.py
# the same json log format from assignment 1/2. filebeat reads these lines
# from docker and sends them to elasticsearch.
#
# new in a3: every line also has "replica" (A, B or C), so in kibana we can
# see which copy of the app handled a request.

import json
import logging
from datetime import datetime, timezone

from replica import REPLICA_ID

# extra fields we allow on a log line (passed with extra={...})
# "api" is "http" or "grpc". it is not called "interface" (or "client") because
# filebeat's elasticsearch template already uses those names for ecs objects, so
# elasticsearch would reject every log line that has them as plain text (found in a2).
EXTRA_FIELDS = ["request_id", "event_id", "seats", "booking_id", "api",
                "grpc_method", "grpc_code", "idempotency_key",
                "method", "path", "status", "duration_ms"]


class JsonFormatter(logging.Formatter):
    def __init__(self, service_name):
        super().__init__()
        self.service_name = service_name

    def format(self, record):
        log_record = {
            "time": datetime.now(timezone.utc).isoformat(),
            "service_name": self.service_name,
            "replica": REPLICA_ID,
            "severity": record.levelname,
            "message": record.getMessage(),
        }

        for field in EXTRA_FIELDS:
            if hasattr(record, field):
                log_record[field] = getattr(record, field)

        return json.dumps(log_record)


def get_logger(name, service_name="ticket-app"):
    # name only keeps the http and grpc loggers apart inside python;
    # both write service_name "ticket-app" because they now run in one process
    logger = logging.getLogger(name)
    if not logger.handlers:  # don't add a second handler if this runs twice
        handler = logging.StreamHandler()
        handler.setFormatter(JsonFormatter(service_name))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logger
