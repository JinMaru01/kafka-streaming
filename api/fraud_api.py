"""
Mock fraud-scoring API (FastAPI) -- Pattern C service.

POST a transaction to /score and get back a fraud score + decision. This stands
in for a real-time ML inference endpoint. The bank simulator calls this for
every transaction and streams the result into Oracle FRAUD_SCORES.

Run:
    pip install -r requirements.txt
    uvicorn fraud_api:app --host 0.0.0.0 --port 8001   # from the api/ folder
"""
import random

from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="Mock Fraud Scoring API", version="1.0.0")
MODEL_VERSION = "fraud-rules-v0.4.1"


class Transaction(BaseModel):
    txn_id: str
    account_id: int
    amount: float
    currency: str = "USD"
    txn_type: str = "PURCHASE"
    merchant: str = ""
    country: str = "US"
    channel: str = "POS"
    ts: str | None = None


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/score")
def score(txn: Transaction) -> dict:
    """Simple explainable rule-based risk score in [0, 0.99]."""
    risk = 0.0
    reasons = []

    if txn.amount > 5000:
        risk += 0.40
        reasons.append("high_amount")
    if txn.country != "US":
        risk += 0.30
        reasons.append("foreign_country")
    if txn.channel == "ONLINE" and txn.amount > 2000:
        risk += 0.20
        reasons.append("online_high_value")
    if txn.txn_type == "WITHDRAWAL" and txn.amount > 1000:
        risk += 0.20
        reasons.append("large_cash_withdrawal")

    risk += random.uniform(0.0, 0.15)            # model noise
    risk = round(min(risk, 0.99), 4)

    decision = "APPROVE" if risk < 0.5 else ("REVIEW" if risk < 0.8 else "DECLINE")

    return {
        "txn_id": txn.txn_id,
        "account_id": txn.account_id,
        "fraud_score": risk,
        "decision": decision,
        "reason": ",".join(reasons) or "none",
        "model_version": MODEL_VERSION,
    }
