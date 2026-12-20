"""Alert rule: AvgMetricValue < 0 (coursework threshold, not operational policy)"""

import json
import logging

import azure.functions as func

app = func.FunctionApp()

log = logging.getLogger(__name__)  # ruff requires

ALERT_THRESHOLD = 0.0  # alert when AvgMetricValue < 0


@app.blob_trigger(
    arg_name="blob", path="streaming-sink/{name}", connection="STREAMING_SINK_STORAGE"
)
def validate_window_file(blob: func.InputStream):
    text = blob.read().decode("utf-8")
    windows = alerts = malformed = 0

    # Each line is one 10-second window for one category
    for line_number, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue  # skip blank lines
        try:
            row = json.loads(line)
            avg = float(row["AvgMetricValue"])
        except (ValueError, KeyError, TypeError) as err:
            # logged and skipped
            malformed += 1
            log.warning(
                json.dumps(
                    {
                        "event": "malformed_line",
                        "blob": blob.name,
                        "line": line_number,
                        "error": str(err),
                    }
                )
            )
            continue

        windows += 1
        if avg < ALERT_THRESHOLD:
            alerts += 1
            # Documented alert, logged as structured JSON to Application Insights
            log.warning(
                json.dumps(
                    {
                        "event": "low_satisfaction_alert",
                        "rule": "AvgMetricValue < 0 (coursework threshold, not operational policy)",
                        "blob": blob.name,
                        "category": row.get("category"),
                        "window_end": row.get("WindowEnd"),
                        "avg_metric_value": avg,
                        "event_volume": row.get("EventVolume"),
                        "max_latency_ms": row.get("MaxLatencyMs"),
                    }
                )
            )

    # One summary line per file processed
    log.info(
        json.dumps(
            {
                "event": "file_processed",
                "blob": blob.name,
                "windows": windows,
                "alerts": alerts,
                "malformed_lines": malformed,
            }
        )
    )
