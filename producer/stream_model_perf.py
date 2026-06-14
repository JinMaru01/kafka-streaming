"""
Bridge: FastAPI streaming endpoint  ->  Kafka  ->  Oracle MODEL_PERFORMANCE.

Consumes the newline-delimited JSON stream from the mock model-performance API
and produces each metric record to the Kafka topic `model.performance`, wrapped
in the schema+payload envelope the JDBC sink needs. The `oracle-sink-model`
connector then appends every record to Oracle's MODEL_PERFORMANCE table.

Usage:
    pip install -r requirements.txt
    # in one terminal, start the API:
    #   cd ../api && uvicorn app:app --port 8000
    python stream_model_perf.py                 # stream until Ctrl+C
    python stream_model_perf.py --count 20       # stream 20 records then stop
    python stream_model_perf.py --interval 0.5   # faster sampling
"""
import argparse
import json

import requests
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "model.performance"
API_URL = "http://localhost:8000/metrics/stream"

# Connect schema mirroring the API payload (Oracle-safe field names).
VALUE_SCHEMA = {
    "type": "struct",
    "optional": False,
    "name": "model_performance",
    "fields": [
        {"field": "model_name",     "type": "string", "optional": False},
        {"field": "model_version",  "type": "string", "optional": True},
        {"field": "ts",             "type": "string", "optional": False},
        {"field": "accuracy",       "type": "double", "optional": True},
        {"field": "precision_score","type": "double", "optional": True},
        {"field": "recall_score",   "type": "double", "optional": True},
        {"field": "f1_score",       "type": "double", "optional": True},
        {"field": "latency_ms",     "type": "double", "optional": True},
        {"field": "request_count",  "type": "int32",  "optional": True},
        {"field": "drift_score",    "type": "double", "optional": True},
    ],
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=0, help="records to stream (0 = endless)")
    ap.add_argument("--interval", type=float, default=1.0, help="API sampling interval (s)")
    args = ap.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    params = {"n": args.count, "interval": args.interval}
    print(f"Streaming {API_URL} -> Kafka topic '{TOPIC}' (Ctrl+C to stop) ...")
    sent = 0
    try:
        with requests.get(API_URL, params=params, stream=True, timeout=None) as resp:
            resp.raise_for_status()
            for line in resp.iter_lines(decode_unicode=True):
                if not line:
                    continue
                record = json.loads(line)
                producer.send(TOPIC, value={"schema": VALUE_SCHEMA, "payload": record})
                producer.flush()
                sent += 1
                print(f"  [{sent}] {record['model_name']} {record['model_version']} "
                      f"acc={record['accuracy']} f1={record['f1_score']} "
                      f"lat={record['latency_ms']}ms drift={record['drift_score']}")
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"Done. Sent {sent} record(s). They are being appended to Oracle MODEL_PERFORMANCE.")


if __name__ == "__main__":
    main()
