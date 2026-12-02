# Daily Currency Exchange Rate ETL

This Astro project runs an Apache Airflow DAG that reads the latest EUR-to-USD, EUR-to-GBP, and EUR-to-JPY reference rates from Frankfurter v2 and stores them in MongoDB. Mongo Express provides a local web interface for inspecting the stored documents.

## Start the stack

1. Start Docker Desktop or a Docker Engine with Docker Compose v2, and install the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli/). Use a CLI release that supports Airflow 3 and `astro dev start`.
2. In this project directory, run `cp .env.example .env`. Replace both example passwords with different values. Use letters and digits for the passwords and keep the database username URL-safe.
3. Run these commands from the project directory. Export the variables every time you use the project from a new terminal session.

   ```sh
   set -a
   . ./.env
   set +a
   astro dev start
   astro dev ps
   astro dev run dags list-import-errors
   ```

4. Open [Airflow](http://localhost:8080). Unpause `currency_exchange_etl` to enable its daily schedule at **20:00 UTC**. For an immediate demo, open the DAG and click **Trigger**.
5. Open [Mongo Express](http://127.0.0.1:8081) and sign in with `FX_EXPRESS_USER` and `FX_EXPRESS_PASSWORD` from `.env`. After a successful run, select `currency_etl` → `exchange_rates`.

`astro dev stop` stops the stack. MongoDB stores its files on the `fx_mongo_data` named volume mounted at `/data/db`. Keep the original MongoDB credentials for an existing volume. The Mongo image creates its root user during initial database setup.

## DAG and XCom handoffs

| Task ID | Operation | Named XCom |
| --- | --- | --- |
| `extract_currency_exchange_rates` | Calls the Frankfurter v2 `/rates` endpoint and records the UTC retrieval timestamp. | Pushes `frankfurter_raw_rates` |
| `transform_exchange_rate_data` | Checks the response for all three quotes, validates dates and positive numeric rates, and maps the API fields to the MongoDB schema. | Pulls `frankfurter_raw_rates` and pushes `normalized_exchange_rates` |
| `load_data_into_mongodb` | Upserts the three prepared documents and logs the insert, match, and modification counts. | Pulls `normalized_exchange_rates` |

Each document includes `base_currency`, `target_currency`, `exchange_rate`, `rate_date`, `source`, and `retrieved_at`. `rate_date` uses the date reported by the API for each pair, and `retrieved_at` includes a UTC offset. MongoDB enforces uniqueness on `(base_currency, target_currency, rate_date)`. When the API returns the same rate date again, including on weekends or holidays, the load updates the existing document for that pair and date. A newly published date creates a new document. Airflow runs one DAG run at a time and retries failed tasks twice.

The Airflow scheduler runs the tasks through LocalExecutor and joins the `fx_data` bridge alongside `mongodb` and `mongo-express`. The scheduler also stays on Astro's `airflow` network. MongoDB accepts connections by the Docker service name `mongodb` without publishing port 27017 to the host. Mongo Express publishes its web port to localhost.

## Verify the output

- In the Airflow Graph view, confirm the three tasks succeeded in sequence. Inspect the extract and transform tasks for both named XCom keys. The load task log reports the number of inserted, matched, and modified documents.
- In Mongo Express, open a stored document to inspect its six exchange-rate fields. Trigger the DAG again while Frankfurter returns the same dates. The same three keys should match, with zero new documents; `retrieved_at` is refreshed.
- After running `astro dev stop` and `astro dev start` with the same `.env`, check that the previously stored documents are still present in Mongo Express.

## References

- [Frankfurter API documentation](https://frankfurter.dev/)
- [Airflow named XComs](https://airflow.apache.org/docs/apache-airflow/3.1.7/core-concepts/xcoms.html)
- [Astronomer Astro CLI](https://github.com/astronomer/astro-cli)
- [MongoDB Docker image](https://github.com/docker-library/docs/blob/master/mongo/README.md)
- [Mongo Express Docker image](https://github.com/mongo-express/mongo-express-docker)
