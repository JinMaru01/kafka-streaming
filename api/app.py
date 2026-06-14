"""
Mock ML model-performance API (FastAPI).

Simulates a model-serving system that reports performance metrics over time.
The /metrics/stream endpoint returns a STREAMING response (newline-delimited
JSON, one metric record per line) so a client can consume it continuously.

Run:
    pip install -r requirements.txt
    uvicorn app:app --host 0.0.0.0 --port 8000   # from the api/ folder

Endpoints:
    GET /health                      -> liveness check
    GET /metrics                     -> a single current metric snapshot
    GET /metrics/stream?n=&interval= -> stream n records (n=0 -> endless),
                                        one every <interval> seconds
"""
import asyncio
import json
import random
from datetime import datetime, timezone

from fastapi import FastAPI
from fastapi.responses import StreamingResponse

app = FastAPI(title="Mock ML Model Performance API", version="1.0.0")

# A couple of pretend models in production.
MODELS = [
    ("fraud-detector", "v1.3.0"),
    ("churn-predictor", "v2.1.0"),
    ("recommender", "v0.9.2"),
]


def make_metric() -> dict:
    """Generate one realistic-looking performance sample.

    NOTE: field names avoid Oracle reserved words (e.g. PRECISION), so the
    sink can auto-create unquoted, upper-cased columns cleanly.
    """
    name, version = random.choice(MODELS)
    accuracy = round(random.uniform(0.85, 0.99), 4)
    precision = round(accuracy - random.uniform(0.0, 0.05), 4)
    recall = round(accuracy - random.uniform(0.0, 0.06), 4)
    f1 = round(2 * precision * recall / (precision + recall), 4)
    return {
        "model_name": name,
        "model_version": version,
        "ts": datetime.now(timezone.utc).isoformat(),
        "accuracy": accuracy,
        "precision_score": precision,
        "recall_score": recall,
        "f1_score": f1,
        "latency_ms": round(random.uniform(8.0, 120.0), 2),
        "request_count": random.randint(50, 5000),
        "drift_score": round(random.uniform(0.0, 0.3), 4),
    }


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> dict:
    return make_metric()


@app.get("/metrics/stream")
async def metrics_stream(n: int = 0, interval: float = 1.0) -> StreamingResponse:
    async def generator():
        produced = 0
        while n == 0 or produced < n:
            yield json.dumps(make_metric()) + "\n"
            produced += 1
            await asyncio.sleep(interval)

    return StreamingResponse(generator(), media_type="application/x-ndjson")
