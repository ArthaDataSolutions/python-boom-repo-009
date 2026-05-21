"""
OAuthApi_CustomerSync

Syncs CRM customers from an OAuth-protected API into a Postgres warehouse using
a Prefect flow. The module reads runtime configuration from environment
variables, retrieves an incremental watermark, acquires an OAuth access token,
fetches customer records updated since the last successful run, maps the source
payload into warehouse-ready rows, upserts those rows into ``dw.dim_customer``,
persists a new watermark, and optionally sends summary or alert emails.

Environment-driven configuration controls OAuth endpoints and credentials, CRM
API paths, database connectivity, watermark storage, SMTP delivery, and HTTP
timeouts.
"""

import json
import os
import smtplib
from datetime import datetime, timezone
from email.message import EmailMessage
from typing import Any, Dict, List, Optional

import httpx
import pandas as pd
from prefect import flow, task, get_run_logger
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

OAUTH_TOKEN_URL = os.environ.get("OAUTH_TOKEN_URL", "https://api.acmecorp-crm.com/oauth2/token")
OAUTH_CLIENT_ID = os.environ.get("OAUTH_CLIENT_ID", "")
OAUTH_CLIENT_SECRET = os.environ.get("OAUTH_CLIENT_SECRET", "")
OAUTH_SCOPE = os.environ.get("OAUTH_SCOPE", "")
CRM_BASE_URL = os.environ.get("CRM_BASE_URL", "https://api.acmecorp-crm.com")
CRM_CUSTOMERS_PATH = os.environ.get("CRM_CUSTOMERS_PATH", "/v1/customers")
DB_URL = os.environ.get("DB_URL", "postgresql+psycopg2://postgres:postgres@localhost:5432/postgres")
WATERMARK_TABLE = os.environ.get("WATERMARK_TABLE", "etl_watermarks")
WATERMARK_PROCESS_NAME = os.environ.get("WATERMARK_PROCESS_NAME", "OAuthApi_CustomerSync")
DEFAULT_LAST_RUN = os.environ.get("DEFAULT_LAST_RUN", "1970-01-01T00:00:00Z")
SMTP_HOST = os.environ.get("SMTP_HOST", "localhost")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "25"))
SMTP_USERNAME = os.environ.get("SMTP_USERNAME", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
SMTP_USE_TLS = os.environ.get("SMTP_USE_TLS", "false").lower() == "true"
MAIL_FROM = os.environ.get("MAIL_FROM", "noreply@acmecorp.com")
AUTH_FAILURE_RECIPIENTS = os.environ.get("AUTH_FAILURE_RECIPIENTS", "integration-ops@acmecorp.com")
SUMMARY_RECIPIENTS = os.environ.get("SUMMARY_RECIPIENTS", "")
HTTP_TIMEOUT_SECONDS = float(os.environ.get("HTTP_TIMEOUT_SECONDS", "60"))

_oauth_token_cache: Dict[str, Any] = {
    "access_token": None,
    "token_type": None,
    "expires_at": None,
}


@task
def get_database_engine() -> Engine:
    """Create and return a SQLAlchemy database engine.

    This task centralizes engine construction for the configured warehouse
    database. It logs task start and completion through Prefect's run logger.

    Returns:
        Engine: A SQLAlchemy engine created from ``DB_URL``.

    Raises:
        Exception: Propagates any exception raised while creating the engine.
    """
    logger = get_run_logger()
    logger.info("Starting task get_database_engine")
    try:
        engine = create_engine(DB_URL, future=True)
        logger.info("Completed task get_database_engine")
        return engine
    except Exception as exc:
        logger.error("Error in get_database_engine: %s", exc)
        raise


@task
def get_last_run_watermark() -> str:
    """Read the last successful run watermark from the database.

    The task ensures the watermark table exists, then looks up the row for the
    configured process name. If a stored timestamp is found, it is normalized to
    a UTC ISO 8601 string when possible. If no row exists, the configured
    default watermark is returned.

    Returns:
        str: The last-run watermark as an ISO-like timestamp string.

    Raises:
        Exception: Propagates any exception raised during database access.
    """
    logger = get_run_logger()
    logger.info("Starting task get_last_run_watermark")
    try:
        engine = create_engine(DB_URL, future=True)
        with engine.begin() as connection:
            connection.execute(
                text(
                    f"""
                    CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} (
                        process_name TEXT PRIMARY KEY,
                        last_run TIMESTAMPTZ NOT NULL
                    )
                    """
                )
            )
            result = connection.execute(
                text(
                    f"""
                    SELECT last_run
                    FROM {WATERMARK_TABLE}
                    WHERE process_name = :process_name
                    """
                ),
                {"process_name": WATERMARK_PROCESS_NAME},
            ).fetchone()

        if result and result[0] is not None:
            last_run_value = result[0]
            if hasattr(last_run_value, "astimezone"):
                last_run_iso = last_run_value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
            else:
                last_run_iso = str(last_run_value)
        else:
            last_run_iso = DEFAULT_LAST_RUN

        logger.info("Completed task get_last_run_watermark")
        return last_run_iso
    except Exception as exc:
        logger.error("Error in get_last_run_watermark: %s", exc)
        raise


@task
def build_token_request_body() -> Dict[str, str]:
    """Build the OAuth client-credentials token request payload.

    The payload always includes grant type, client ID, and client secret. The
    optional scope is included only when configured.

    Returns:
        Dict[str, str]: Form-encoded fields for the token request.

    Raises:
        Exception: Propagates any unexpected exception during payload assembly.
    """
    logger = get_run_logger()
    logger.info("Starting task build_token_request_body")
    try:
        payload = {
            "grant_type": "client_credentials",
            "client_id": OAUTH_CLIENT_ID,
            "client_secret": OAUTH_CLIENT_SECRET,
        }
        if OAUTH_SCOPE:
            payload["scope"] = OAUTH_SCOPE
        logger.info("Completed task build_token_request_body")
        return payload
    except Exception as exc:
        logger.error("Error in build_token_request_body: %s", exc)
        raise


@task
def request_oauth_token(token_request_body: Dict[str, str]) -> Dict[str, Any]:
    """Request or reuse an OAuth access token.

    This task first checks an in-memory token cache and returns the cached token
    when it is still valid for at least 60 more seconds. Otherwise, it performs
    a POST request to the configured OAuth token endpoint using the supplied
    form body, stores the token metadata in the cache, and returns the parsed
    response details.

    Args:
        token_request_body: Form fields to send to the OAuth token endpoint.

    Returns:
        Dict[str, Any]: A dictionary containing token metadata. On a fresh
        request, the return value includes ``access_token``, ``token_type``,
        ``expires_at``, and ``raw_response``. On a cache hit, it includes
        ``access_token``, ``token_type``, and ``expires_at``.

    Raises:
        Exception: Propagates HTTP, parsing, or other runtime exceptions.
    """
    logger = get_run_logger()
    logger.info("Starting task request_oauth_token")
    try:
        now = datetime.now(timezone.utc).timestamp()
        if (
            _oauth_token_cache.get("access_token")
            and _oauth_token_cache.get("expires_at")
            and float(_oauth_token_cache["expires_at"]) > now + 60
        ):
            logger.info("Completed task request_oauth_token")
            return {
                "access_token": _oauth_token_cache["access_token"],
                "token_type": _oauth_token_cache.get("token_type", "Bearer"),
                "expires_at": _oauth_token_cache["expires_at"],
            }

        with httpx.Client(timeout=HTTP_TIMEOUT_SECONDS) as client:
            response = client.post(
                OAUTH_TOKEN_URL,
                data=token_request_body,
                headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
            )
            response.raise_for_status()
            token_response = response.json()

        access_token = token_response.get("access_token")
        token_type = token_response.get("token_type", "Bearer")
        expires_in = int(token_response.get("expires_in", 3600))
        expires_at = datetime.now(timezone.utc).timestamp() + expires_in

        _oauth_token_cache["access_token"] = access_token
        _oauth_token_cache["token_type"] = token_type
        _oauth_token_cache["expires_at"] = expires_at

        logger.info("Completed task request_oauth_token")
        return {
            "access_token": access_token,
            "token_type": token_type,
            "expires_at": expires_at,
            "raw_response": token_response,
        }
    except Exception as exc:
        logger.error("Error in request_oauth_token: %s", exc)
        raise


@task
def extract_access_token_from_response(token_response: Dict[str, Any]) -> str:
    """Extract the access token string from a token response payload.

    Args:
        token_response: Parsed token response dictionary.

    Returns:
        str: The access token if present; otherwise an empty string.

    Raises:
        Exception: Propagates any unexpected exception during extraction.
    """
    logger = get_run_logger()
    logger.info("Starting task extract_access_token_from_response")
    try:
        access_token = token_response.get("access_token")
        logger.info("Completed task extract_access_token_from_response")
        return access_token or ""
    except Exception as exc:
        logger.error("Error in extract_access_token_from_response: %s", exc)
        raise


@task
def send_email_notification(subject: str, body: str, recipients: str) -> None:
    """Send a plain-text email notification through SMTP.

    The ``recipients`` argument is expected to be a comma-separated string. If
    no non-empty recipient addresses are provided, the task exits without
    sending an email.

    Args:
        subject: Email subject line.
        body: Plain-text email body.
        recipients: Comma-separated recipient email addresses.

    Returns:
        None: This task does not return a value.

    Raises:
        Exception: Propagates SMTP or message-construction exceptions.
    """
    logger = get_run_logger()
    logger.info("Starting task send_email_notification")
    try:
        recipient_list = [email.strip() for email in recipients.split(",") if email.strip()]
        if not recipient_list:
            logger.info("Completed task send_email_notification")
            return

        message = EmailMessage()
        message["From"] = MAIL_FROM
        message["To"] = ", ".join(recipient_list)
        message["Subject"] = subject
        message.set_content(body)

        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30) as smtp:
            if SMTP_USE_TLS:
                smtp.starttls()
            if SMTP_USERNAME:
                smtp.login(SMTP_USERNAME, SMTP_PASSWORD)
            smtp.send_message(message)

        logger.info("Completed task send_email_notification")
    except Exception as exc:
        logger.error("Error in send_email_notification: %s", exc)
        raise


@task
def get_customers(access_token: str, last_run: str) -> List[Dict[str, Any]]:
    """Fetch customer records updated since the supplied watermark.

    The task calls the configured CRM customers endpoint with a bearer token and
    an ``updatedSince`` query parameter. It supports several common response
    shapes for both records and pagination links, aggregating all pages into a
    single list.

    Args:
        access_token: OAuth bearer token used to authorize CRM API requests.
        last_run: Incremental watermark sent as the ``updatedSince`` parameter.

    Returns:
        List[Dict[str, Any]]: A combined list of customer objects from all
        retrieved pages.

    Raises:
        Exception: Propagates HTTP, JSON parsing, or other runtime exceptions.
    """
    logger = get_run_logger()
    logger.info("Starting task get_customers")
    try:
        all_customers: List[Dict[str, Any]] = []
        next_url: Optional[str] = f"{CRM_BASE_URL.rstrip('/')}{CRM_CUSTOMERS_PATH}"
        params: Optional[Dict[str, Any]] = {"updatedSince": last_run}
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
        }

        with httpx.Client(timeout=HTTP_TIMEOUT_SECONDS) as client:
            while next_url:
                response = client.get(next_url, headers=headers, params=params)
                response.raise_for_status()
                payload = response.json()

                if isinstance(payload, dict):
                    page_customers = payload.get("customers") or payload.get("data") or payload.get("items") or []
                    if isinstance(page_customers, list):
                        all_customers.extend(page_customers)

                    next_link = payload.get("next") or payload.get("nextPageUrl") or payload.get("next_page_url")
                    if next_link:
                        next_url = next_link if str(next_link).startswith("http") else f"{CRM_BASE_URL.rstrip('/')}/{str(next_link).lstrip('/')}"
                        params = None
                    else:
                        next_url = None
                elif isinstance(payload, list):
                    all_customers.extend(payload)
                    next_url = None
                else:
                    next_url = None

        logger.info("Completed task get_customers")
        return all_customers
    except Exception as exc:
        logger.error("Error in get_customers: %s", exc)
        raise


@task
def parse_customer_pages_to_profile(customers_payload: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Normalize the fetched customer payload into a serializable list.

    The current implementation performs a JSON round-trip to produce a parsed
    structure suitable for downstream mapping.

    Args:
        customers_payload: Raw customer records collected from the CRM API.

    Returns:
        List[Dict[str, Any]]: Parsed customer records.

    Raises:
        Exception: Propagates serialization or parsing exceptions.
    """
    logger = get_run_logger()
    logger.info("Starting task parse_customer_pages_to_profile")
    try:
        parsed = json.loads(json.dumps(customers_payload))
        logger.info("Completed task parse_customer_pages_to_profile")
        return parsed
    except Exception as exc:
        logger.error("Error in parse_customer_pages_to_profile: %s", exc)
        raise


@task
def map_customer_to_warehouse(customers: List[Dict[str, Any]]) -> pd.DataFrame:
    """Map CRM customer objects into a warehouse-ready DataFrame.

    The task flattens selected nested fields, derives a full name when a single
    name field is not present, stamps each row with the current ingestion time,
    and removes duplicate ``customer_id`` values while keeping the last
    occurrence.

    Args:
        customers: Parsed CRM customer records.

    Returns:
        pd.DataFrame: A DataFrame containing warehouse dimension columns for
        ``dw.dim_customer``.

    Raises:
        Exception: Propagates any exception raised during transformation.
    """
    logger = get_run_logger()
    logger.info("Starting task map_customer_to_warehouse")
    try:
        rows: List[Dict[str, Any]] = []
        for customer in customers:
            address = customer.get("address") or {}
            # Flatten nested CRM customer JSON into warehouse dimension columns.
            rows.append(
                {
                    "customer_id": customer.get("id"),
                    "customer_number": customer.get("customerNumber") or customer.get("customer_number"),
                    "full_name": customer.get("name") or " ".join(
                        [part for part in [customer.get("firstName"), customer.get("lastName")] if part]
                    ).strip(),
                    "email": customer.get("email"),
                    "phone": customer.get("phone"),
                    "status": customer.get("status"),
                    "address_line_1": address.get("line1") or address.get("address1"),
                    "address_line_2": address.get("line2") or address.get("address2"),
                    "city": address.get("city"),
                    "state": address.get("state"),
                    "postal_code": address.get("postalCode") or address.get("zip"),
                    "country": address.get("country"),
                    "source_updated_at": customer.get("updatedAt") or customer.get("lastModifiedDate"),
                    "ingested_at": datetime.now(timezone.utc),
                }
            )

        dataframe = pd.DataFrame(rows)
        if not dataframe.empty:
            dataframe = dataframe.drop_duplicates(subset=["customer_id"], keep="last")

        logger.info("Completed task map_customer_to_warehouse")
        return dataframe
    except Exception as exc:
        logger.error("Error in map_customer_to_warehouse: %s", exc)
        raise


@task
def upsert_into_dim_customer(customer_df: pd.DataFrame) -> int:
    """Upsert customer rows into ``dw.dim_customer``.

    The task converts the input DataFrame into record dictionaries and executes
    a bulk ``INSERT ... ON CONFLICT DO UPDATE`` statement keyed on
    ``customer_id``. If the DataFrame is empty, no database work is performed.

    Args:
        customer_df: Warehouse-shaped customer rows to persist.

    Returns:
        int: The number of records submitted for upsert.

    Raises:
        Exception: Propagates any exception raised during database execution.
    """
    logger = get_run_logger()
    logger.info("Starting task upsert_into_dim_customer")
    try:
        if customer_df.empty:
            logger.info("Completed task upsert_into_dim_customer")
            return 0

        engine = create_engine(DB_URL, future=True)
        records = customer_df.to_dict(orient="records")

        upsert_sql = text(
            """
            INSERT INTO dw.dim_customer (
                customer_id,
                customer_number,
                full_name,
                email,
                phone,
                status,
                address_line_1,
                address_line_2,
                city,
                state,
                postal_code,
                country,
                source_updated_at,
                ingested_at
            ) VALUES (
                :customer_id,
                :customer_number,
                :full_name,
                :email,
                :phone,
                :status,
                :address_line_1,
                :address_line_2,
                :city,
                :state,
                :postal_code,
                :country,
                :source_updated_at,
                :ingested_at
            )
            ON CONFLICT (customer_id) DO UPDATE SET
                customer_number = EXCLUDED.customer_number,
                full_name = EXCLUDED.full_name,
                email = EXCLUDED.email,
                phone = EXCLUDED.phone,
                status = EXCLUDED.status,
                address_line_1 = EXCLUDED.address_line_1,
                address_line_2 = EXCLUDED.address_line_2,
                city = EXCLUDED.city,
                state = EXCLUDED.state,
                postal_code = EXCLUDED.postal_code,
                country = EXCLUDED.country,
                source_updated_at = EXCLUDED.source_updated_at,
                ingested_at = EXCLUDED.ingested_at
            """
        )

        with engine.begin() as connection:
            connection.execute(upsert_sql, records)

        row_count = len(records)
        logger.info("Completed task upsert_into_dim_customer")
        return row_count
    except Exception as exc:
        logger.error("Error in upsert_into_dim_customer: %s", exc)
        raise


@task
def persist_watermark(customers: List[Dict[str, Any]]) -> str:
    """Persist the latest source update timestamp as the new watermark.

    The task scans the customer payload for ``updatedAt`` or
    ``lastModifiedDate`` values and stores the maximum value for the configured
    process. If no source timestamps are present, it uses the current UTC time.

    Args:
        customers: Parsed customer records used to derive the latest watermark.

    Returns:
        str: The watermark value written to the database.

    Raises:
        Exception: Propagates any exception raised during watermark derivation or
        persistence.
    """
    logger = get_run_logger()
    logger.info("Starting task persist_watermark")
    try:
        latest_timestamp = DEFAULT_LAST_RUN
        candidate_values: List[str] = []

        for customer in customers:
            updated_at = customer.get("updatedAt") or customer.get("lastModifiedDate")
            if updated_at:
                candidate_values.append(str(updated_at))

        if candidate_values:
            latest_timestamp = max(candidate_values)
        else:
            latest_timestamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

        engine = create_engine(DB_URL, future=True)
        with engine.begin() as connection:
            connection.execute(
                text(
                    f"""
                    CREATE TABLE IF NOT EXISTS {WATERMARK_TABLE} (
                        process_name TEXT PRIMARY KEY,
                        last_run TIMESTAMPTZ NOT NULL
                    )
                    """
                )
            )
            connection.execute(
                text(
                    f"""
                    INSERT INTO {WATERMARK_TABLE} (process_name, last_run)
                    VALUES (:process_name, :last_run)
                    ON CONFLICT (process_name)
                    DO UPDATE SET last_run = EXCLUDED.last_run
                    """
                ),
                {
                    "process_name": WATERMARK_PROCESS_NAME,
                    "last_run": latest_timestamp,
                },
            )

        logger.info("Completed task persist_watermark")
        return latest_timestamp
    except Exception as exc:
        logger.error("Error in persist_watermark: %s", exc)
        raise


@task
def send_run_summary(rows_upserted: int, watermark: str) -> None:
    """Log and optionally email a run summary.

    If summary recipients are configured, the task submits an asynchronous email
    notification containing the number of upserted rows and the persisted
    watermark.

    Args:
        rows_upserted: Number of customer rows written to the warehouse.
        watermark: Watermark persisted for the completed run.

    Returns:
        None: This task does not return a value.

    Raises:
        Exception: Propagates any exception raised while building or submitting
        the summary notification.
    """
    logger = get_run_logger()
    logger.info("Starting task send_run_summary")
    try:
        message = f"CRM customer sync complete. Rows upserted: {rows_upserted}. Watermark: {watermark}"
        logger.info(message)
        if SUMMARY_RECIPIENTS.strip():
            send_email_notification.submit(
                subject="OAuthApi_CustomerSync Run Summary",
                body=message,
                recipients=SUMMARY_RECIPIENTS,
            )
        logger.info("Completed task send_run_summary")
    except Exception as exc:
        logger.error("Error in send_run_summary: %s", exc)
        raise


@flow(name="OAuthApi_CustomerSync")
def OAuthApi_CustomerSync() -> None:
    """Run the end-to-end CRM customer synchronization flow.

    The flow retrieves the last watermark, builds and submits an OAuth token
    request, validates that an access token was returned, fetches incremental
    customer data, transforms it into warehouse format, upserts the target
    dimension table, persists a new watermark, and emits a run summary. If token
    acquisition fails, an alert email is sent and the flow aborts.

    Returns:
        None: The flow orchestrates side effects and does not return a value.

    Raises:
        RuntimeError: If an OAuth access token cannot be acquired.
        Exception: Propagates exceptions raised by downstream tasks.
    """
    last_run = get_last_run_watermark()
    token_request_body = build_token_request_body()
    token_response = request_oauth_token(token_request_body)
    access_token = extract_access_token_from_response(token_response)

    if not access_token:
        send_email_notification(
            subject="Alert: OAuth Token Failed",
            body="Failed to acquire CRM OAuth token; customer sync aborted.",
            recipients=AUTH_FAILURE_RECIPIENTS,
        )
        raise RuntimeError("Failed to acquire CRM OAuth token; customer sync aborted.")

    customers_payload = get_customers(access_token, last_run)
    parsed_customers = parse_customer_pages_to_profile(customers_payload)
    customer_df = map_customer_to_warehouse(parsed_customers)
    rows_upserted = upsert_into_dim_customer(customer_df)
    watermark = persist_watermark(parsed_customers)
    send_run_summary(rows_upserted, watermark)


if __name__ == "__main__":
    OAuthApi_CustomerSync()