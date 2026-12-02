"""Daily Airflow ETL for EUR exchange rates from Frankfurter to MongoDB."""

import logging
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task

from fx_pipeline.rates import (
    COLLECTION,
    DATABASE,
    fetch_rates,
    normalize_rates,
    upsert_rates,
)

LOG = logging.getLogger(__name__)
RAW_RATES_KEY = "frankfurter_raw_rates"
NORMALIZED_RATES_KEY = "normalized_exchange_rates"


@dag(
    dag_id="currency_exchange_etl",
    description="Extract, transform, and load daily currency exchange rates into MongoDB",
    schedule="0 20 * * *",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["etl", "frankfurter", "mongodb"],
)
def currency_exchange_etl():
    @task(do_xcom_push=False)
    def extract_currency_exchange_rates():
        ti = get_current_context()["ti"]
        payload = fetch_rates()
        ti.xcom_push(key=RAW_RATES_KEY, value=payload)
        LOG.info("Pushed %d raw rows to XCom %s", len(payload["rows"]), RAW_RATES_KEY)

    @task(do_xcom_push=False)
    def transform_exchange_rate_data():
        ti = get_current_context()["ti"]
        raw = ti.xcom_pull(
            task_ids="extract_currency_exchange_rates", key=RAW_RATES_KEY
        )
        documents = normalize_rates(raw)
        ti.xcom_push(key=NORMALIZED_RATES_KEY, value=documents)
        LOG.info("Pushed %d documents to XCom %s", len(documents), NORMALIZED_RATES_KEY)

    @task(do_xcom_push=False)
    def load_data_into_mongodb():
        ti = get_current_context()["ti"]
        documents = ti.xcom_pull(
            task_ids="transform_exchange_rate_data", key=NORMALIZED_RATES_KEY
        )
        counts = upsert_rates(documents)
        LOG.info("MongoDB %s.%s upsert result %s", DATABASE, COLLECTION, counts)

    extract = extract_currency_exchange_rates()
    transform = transform_exchange_rate_data()
    load = load_data_into_mongodb()
    extract >> transform >> load


currency_exchange_etl()
