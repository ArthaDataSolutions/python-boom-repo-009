# OAuthApi_CustomerSync

## Purpose

`OAuthApi_CustomerSync` is a Prefect-based ETL module that incrementally synchronizes customer data from an OAuth-protected CRM API into a Postgres warehouse table, `dw.dim_customer`.

The module is designed to:

- authenticate with a CRM API using the OAuth 2.0 client credentials flow,
- fetch customer records updated since the last successful run,
- flatten and normalize source JSON into warehouse columns,
- upsert records into the warehouse dimension table,
- persist a new watermark for incremental processing,
- send alert and summary emails.

## Data Flow

1. **Load configuration** from environment variables at import time.
2. **Read watermark** from the configured watermark table.
3. **Build OAuth request payload** using client credentials.
4. **Request OAuth token** or reuse a cached in-memory token if still valid.
5. **Extract access token** from the token response.
6. **Abort with alert email** if no access token is available.
7. **Fetch customers** from the CRM API using `updatedSince=<last_run>`.
8. **Parse payload** into a normalized Python list.
9. **Map records** into a pandas `DataFrame` aligned to `dw.dim_customer`.
10. **Upsert rows** into the warehouse using `ON CONFLICT (customer_id)`.
11. **Persist watermark** using the latest source update timestamp found.
12. **Send run summary** via log and optional email.

## Function Reference

| Name | Type | Description | Returns |
|---|---|---|---|
| `get_database_engine` | Prefect task | Creates a SQLAlchemy engine for the configured database. | `Engine` |
| `get_last_run_watermark` | Prefect task | Ensures the watermark table exists and retrieves the last run timestamp for this process. | `str` |
| `build_token_request_body` | Prefect task | Builds the OAuth client credentials request payload. | `Dict[str, str]` |
| `request_oauth_token` | Prefect task | Retrieves an OAuth token from cache or from the token endpoint. | `Dict[str, Any]` |
| `extract_access_token_from_response` | Prefect task | Pulls the `access_token` field from the token response. | `str` |
| `send_email_notification` | Prefect task | Sends a plain-text email to comma-separated recipients. | `None` |
| `get_customers` | Prefect task | Fetches customer records updated since the watermark, following pagination when present. | `List[Dict[str, Any]]` |
| `parse_customer_pages_to_profile` | Prefect task | Performs a JSON round-trip normalization of the fetched payload. | `List[Dict[str, Any]]` |
| `map_customer_to_warehouse` | Prefect task | Flattens CRM customer JSON into warehouse-ready columns in a pandas DataFrame. | `pd.DataFrame` |
| `upsert_into_dim_customer` | Prefect task | Bulk upserts customer rows into `dw.dim_customer`. | `int` |
| `persist_watermark` | Prefect task | Stores the latest source timestamp as the new process watermark. | `str` |
| `send_run_summary` | Prefect task | Logs and optionally emails a summary of the completed run. | `None` |
| `OAuthApi_CustomerSync` | Prefect flow | Orchestrates the full customer sync process end to end. | `None` |

## Configuration / Environment Variables

The module reads all configuration from environment variables.

### OAuth / API

| Variable | Default | Purpose |
|---|---|---|
| `OAUTH_TOKEN_URL` | `https://api.acmecorp-crm.com/oauth2/token` | OAuth token endpoint. |
| `OAUTH_CLIENT_ID` | `""` | OAuth client ID. |
| `OAUTH_CLIENT_SECRET` | `""` | OAuth client secret. |
| `OAUTH_SCOPE` | `""` | Optional OAuth scope. |
| `CRM_BASE_URL` | `https://api.acmecorp-crm.com` | Base CRM API URL. |
| `CRM_CUSTOMERS_PATH` | `/v1/customers` | Relative path for customer extraction. |
| `HTTP_TIMEOUT_SECONDS` | `60` | HTTP timeout for token and CRM requests. |

### Database / Watermarking

| Variable | Default | Purpose |
|---|---|---|
| `DB_URL` | `postgresql+psycopg2://postgres:postgres@localhost:5432/postgres` | SQLAlchemy connection string for the warehouse database. |
| `WATERMARK_TABLE` | `etl_watermarks` | Table used to store process watermarks. |
| `WATERMARK_PROCESS_NAME` | `OAuthApi_CustomerSync` | Process key used in the watermark table. |
| `DEFAULT_LAST_RUN` | `1970-01-01T00:00:00Z` | Fallback watermark when no prior run exists. |

### Email / Notifications

| Variable | Default | Purpose |
|---|---|---|
| `SMTP_HOST` | `localhost` | SMTP server hostname. |
| `SMTP_PORT` | `25` | SMTP server port. |
| `SMTP_USERNAME` | `""` | Optional SMTP username. |
| `SMTP_PASSWORD` | `""` | Optional SMTP password. |
| `SMTP_USE_TLS` | `false` | Whether to call `starttls()` before login/send. |
| `MAIL_FROM` | `noreply@acmecorp.com` | Sender address for notifications. |
| `AUTH_FAILURE_RECIPIENTS` | `integration-ops@acmecorp.com` | Recipients for OAuth failure alerts. |
| `SUMMARY_RECIPIENTS` | `""` | Optional recipients for run summary emails. |

## Warehouse Mapping

The transformation maps CRM payload fields into these warehouse columns:

- `customer_id`
- `customer_number`
- `full_name`
- `email`
- `phone`
- `status`
- `address_line_1`
- `address_line_2`
- `city`
- `state`
- `postal_code`
- `country`
- `source_updated_at`
- `ingested_at`

Notable mapping behavior:

- `full_name` uses `name` when present, otherwise concatenates `firstName` and `lastName`.
- Address fields are read from `customer["address"]`.
- `source_updated_at` uses `updatedAt` or `lastModifiedDate`.
- Duplicate `customer_id` rows are dropped, keeping the last occurrence.

## Operational Notes

- OAuth tokens are cached in memory in `_oauth_token_cache` and reused until close to expiration.
- The flow creates a new SQLAlchemy engine in several tasks rather than sharing one engine instance.
- Watermark table creation uses dynamic SQL with an environment-controlled table name.
- Summary emails are submitted asynchronously from `send_run_summary` using `send_email_notification.submit(...)`.
- If no access token is returned, the flow sends an alert email and raises `RuntimeError`.

## Usage Example

### Run as a script

```python
import os

os.environ["OAUTH_CLIENT_ID"] = "your-client-id"
os.environ["OAUTH_CLIENT_SECRET"] = "your-client-secret"
os.environ["DB_URL"] = "postgresql+psycopg2://user:password@host:5432/warehouse"
os.environ["SUMMARY_RECIPIENTS"] = "dataops@example.com"

from OAuthApi_CustomerSync import OAuthApi_CustomerSync

OAuthApi_CustomerSync()
```

### Command line

```bash
export OAUTH_CLIENT_ID="your-client-id"
export OAUTH_CLIENT_SECRET="your-client-secret"
export DB_URL="postgresql+psycopg2://user:password@host:5432/warehouse"
python OAuthApi_CustomerSync.py
```

## Expected Outputs

Successful execution produces:

- upserted rows in `dw.dim_customer`,
- a persisted watermark row in the configured watermark table,
- log messages for each task,
- optional summary email notifications,
- alert email notifications if OAuth token acquisition fails.
