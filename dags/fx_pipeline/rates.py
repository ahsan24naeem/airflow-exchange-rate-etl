"""Retrieve, validate, and store three EUR exchange rates."""

import json
import math
import os
from datetime import date, datetime, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen

API_ENDPOINT = "https://api.frankfurter.dev/v2/rates"
BASE_CURRENCY = "EUR"
TARGET_CURRENCIES = ("USD", "GBP", "JPY")
DATABASE = "currency_etl"
COLLECTION = "exchange_rates"
RATE_KEY = ("base_currency", "target_currency", "rate_date")


def fetch_rates():
    query = urlencode({"base": BASE_CURRENCY, "quotes": ",".join(TARGET_CURRENCIES)})
    request = Request(f"{API_ENDPOINT}?{query}", headers={"Accept": "application/json"})
    with urlopen(request, timeout=20) as response:
        rows = json.load(response)

    if not isinstance(rows, list) or not rows:
        raise ValueError("Frankfurter returned no rate rows or an unexpected response format")

    return {
        "rows": rows,
        "retrieved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def normalize_rates(payload):
    if not payload:
        raise ValueError("Missing raw Frankfurter rates in XCom")

    by_quote = {}
    for row in payload["rows"]:
        if not isinstance(row, dict) or row.get("base") != BASE_CURRENCY:
            raise ValueError("Unexpected row or base currency in the Frankfurter response")

        quote = row.get("quote")
        if quote not in TARGET_CURRENCIES or quote in by_quote:
            raise ValueError(f"Unexpected or repeated quote currency: {quote!r}")

        rate = row.get("rate")
        if type(rate) not in (int, float) or not math.isfinite(rate) or rate <= 0:
            raise ValueError(f"Invalid exchange rate for {BASE_CURRENCY}/{quote}: {rate!r}")

        rate_date = row.get("date")
        if not isinstance(rate_date, str):
            raise ValueError(f"Missing or invalid rate date for {BASE_CURRENCY}/{quote}")

        by_quote[quote] = {
            "base_currency": BASE_CURRENCY,
            "target_currency": quote,
            "exchange_rate": float(rate),
            "rate_date": date.fromisoformat(rate_date).isoformat(),
            "source": "Frankfurter API",
            "retrieved_at": payload["retrieved_at"],
        }

    missing = set(TARGET_CURRENCIES) - by_quote.keys()
    if missing:
        raise ValueError(f"Missing Frankfurter quote currencies: {', '.join(sorted(missing))}")

    return [by_quote[quote] for quote in TARGET_CURRENCIES]


def upsert_rates(documents):
    from pymongo import MongoClient, UpdateOne

    if not documents:
        raise ValueError("Missing normalized exchange rates in XCom")

    operations = [
        UpdateOne(
            {field: document[field] for field in RATE_KEY},
            {"$set": document},
            upsert=True,
        )
        for document in documents
    ]

    with MongoClient(
        host=os.environ.get("FX_MONGO_HOST", "mongodb"),
        port=int(os.environ.get("FX_MONGO_PORT", "27017")),
        username=os.environ["FX_MONGO_USER"],
        password=os.environ["FX_MONGO_PASSWORD"],
        authSource="admin",
        timeoutMS=25_000,
        serverSelectionTimeoutMS=10_000,
    ) as client:
        collection = client[DATABASE][COLLECTION]
        collection.create_index([(field, 1) for field in RATE_KEY], unique=True)
        result = collection.bulk_write(operations, ordered=False)

    return {
        "matched": result.matched_count,
        "modified": result.modified_count,
        "inserted": result.upserted_count,
    }
