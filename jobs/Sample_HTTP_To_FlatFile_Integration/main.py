"""Process: Sample_HTTP_To_FlatFile_Integration.

This module implements a Prefect-based integration that reads order data from an
HTTP endpoint, normalizes the returned JSON payload into a flat tabular shape,
splits records by order status, and writes the results to CSV files.

The integration expects a JSON response from a REST API orders endpoint. The
response may be either:

* a list of order objects,
* a dictionary containing an ``orders`` list,
* a dictionary containing a ``data`` list, or
* a single order object represented as a dictionary.

Mapped records are written into two flat files:

* ``complete_orders.csv`` for orders whose status is ``complete`` or
  ``completed``
* ``pending_orders.csv`` for all other orders

If the flow fails at any point, it attempts to send an email notification using
the configured SMTP settings.
"""

import csv
import json
import os
import smtplib
from email.message import EmailMessage
from typing import Any, Dict, List, Tuple

import httpx
from prefect import flow, task
from prefect.logging import get_run_logger


ORDERS_API_URL = os.environ.get("ORDERS_API_URL", "https://api.example.com/orders")
ORDERS_API_METHOD = os.environ.get("ORDERS_API_METHOD", "GET")
ORDERS_API_CONTENT_TYPE = os.environ.get("ORDERS_API_CONTENT_TYPE", "application/json")
OUTPUT_DIRECTORY = os.environ.get("OUTPUT_DIRECTORY", ".")
COMPLETE_ORDERS_FILE = os.environ.get("COMPLETE_ORDERS_FILE", "complete_orders.csv")
PENDING_ORDERS_FILE = os.environ.get("PENDING_ORDERS_FILE", "pending_orders.csv")
SMTP_HOST = os.environ.get("SMTP_HOST", "localhost")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "25"))
SMTP_USERNAME = os.environ.get("SMTP_USERNAME", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
SMTP_USE_TLS = os.environ.get("SMTP_USE_TLS", "false").lower() == "true"
ERROR_EMAIL_FROM = os.environ.get("ERROR_EMAIL_FROM", "noreply@example.com")
ERROR_EMAIL_TO = os.environ.get("ERROR_EMAIL_TO", "ops@example.com")


@task
def get_orders_http() -> List[Dict[str, Any]]:
    """Retrieve order data from the configured HTTP endpoint.

    This task issues an HTTP request using the configured method and URL,
    validates the response status, parses the response body as JSON, and
    normalizes several supported payload shapes into a list of order
    dictionaries.

    Supported payload structures include:

    * a top-level list of order objects,
    * a dictionary with an ``orders`` key containing a list,
    * a dictionary with a ``data`` key containing a list, or
    * a single dictionary representing one order.

    Returns:
        List[Dict[str, Any]]: A normalized list of order records.

    Raises:
        httpx.HTTPError: If the HTTP request fails or returns a non-success
            status code.
        json.JSONDecodeError: If the response body is not valid JSON.
        ValueError: If the JSON payload structure is unsupported.
        Exception: Re-raises any unexpected exception after logging.
    """
    logger = get_run_logger()
    logger.info("Starting task get_orders_http")
    try:
        headers = {"Accept": ORDERS_API_CONTENT_TYPE}
        with httpx.Client(timeout=60.0) as client:
            response = client.request(ORDERS_API_METHOD, ORDERS_API_URL, headers=headers)
            response.raise_for_status()

        payload = json.loads(response.text)

        if isinstance(payload, list):
            orders = payload
        elif isinstance(payload, dict):
            if isinstance(payload.get("orders"), list):
                orders = payload["orders"]
            elif isinstance(payload.get("data"), list):
                orders = payload["data"]
            else:
                orders = [payload]
        else:
            raise ValueError("Unsupported JSON payload structure returned by orders API")

        logger.info("Completed task get_orders_http")
        return orders
    except Exception as exc:
        logger.error("Error in task get_orders_http: %s", exc, exc_info=True)
        raise


@task
def map_orders_to_csv(orders: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Map raw order objects into a flat CSV-friendly row structure.

    Each input order is transformed into a dictionary containing a consistent
    set of output fields. The task also performs light normalization, such as
    deriving ``customer_name`` from nested customer fields when a direct value
    is not present and trimming the ``status`` field.

    Args:
        orders: A list of raw order dictionaries returned by the source API.

    Returns:
        List[Dict[str, Any]]: A list of flattened row dictionaries ready to be
        written to CSV.

    Raises:
        Exception: Re-raises any unexpected exception after logging.
    """
    logger = get_run_logger()
    logger.info("Starting task map_orders_to_csv")
    try:
        mapped_rows: List[Dict[str, Any]] = []

        for order in orders:
            # Flatten common order fields into a CSV-friendly structure.
            mapped_row = {
                "order_id": order.get("id", order.get("order_id", "")),
                "customer_id": order.get("customer_id", ""),
                "customer_name": (
                    order.get("customer_name")
                    or (
                        f"{order.get('customer', {}).get('first_name', '')} {order.get('customer', {}).get('last_name', '')}".strip()
                        if isinstance(order.get("customer"), dict)
                        else ""
                    )
                ),
                "status": str(order.get("status", "")).strip(),
                "order_date": order.get("order_date", order.get("created_at", "")),
                "total_amount": order.get("total_amount", order.get("amount", "")),
                "currency": order.get("currency", ""),
            }
            mapped_rows.append(mapped_row)

        logger.info("Completed task map_orders_to_csv")
        return mapped_rows
    except Exception as exc:
        logger.error("Error in task map_orders_to_csv: %s", exc, exc_info=True)
        raise


@task
def check_order_status(mapped_rows: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Split mapped rows into complete and pending order groups.

    Rows whose normalized status is ``complete`` or ``completed`` are routed to
    the complete output collection. All other rows are treated as pending.

    Args:
        mapped_rows: A list of flattened order row dictionaries.

    Returns:
        Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]: A two-item tuple
        containing:

        * the list of complete orders
        * the list of pending orders

    Raises:
        Exception: Re-raises any unexpected exception after logging.
    """
    logger = get_run_logger()
    logger.info("Starting task check_order_status")
    try:
        complete_orders: List[Dict[str, Any]] = []
        pending_orders: List[Dict[str, Any]] = []

        for row in mapped_rows:
            status = str(row.get("status", "")).strip().lower()
            if status in {"complete", "completed"}:
                complete_orders.append(row)
            else:
                pending_orders.append(row)

        logger.info("Completed task check_order_status")
        return complete_orders, pending_orders
    except Exception as exc:
        logger.error("Error in task check_order_status: %s", exc, exc_info=True)
        raise


@task
def write_complete_orders(complete_orders: List[Dict[str, Any]]) -> str:
    """Write complete order rows to the configured CSV file.

    The task ensures the output directory exists, writes a header row, and then
    writes each complete order record using a fixed field order.

    Args:
        complete_orders: A list of mapped order rows classified as complete.

    Returns:
        str: The filesystem path of the generated CSV file.

    Raises:
        OSError: If the output directory or file cannot be created or written.
        Exception: Re-raises any unexpected exception after logging.
    """
    logger = get_run_logger()
    logger.info("Starting task write_complete_orders")
    try:
        os.makedirs(OUTPUT_DIRECTORY, exist_ok=True)
        output_path = os.path.join(OUTPUT_DIRECTORY, COMPLETE_ORDERS_FILE)
        fieldnames = ["order_id", "customer_id", "customer_name", "status", "order_date", "total_amount", "currency"]

        with open(output_path, "w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
            writer.writeheader()
            for row in complete_orders:
                writer.writerow(row)

        logger.info("Completed task write_complete_orders")
        return output_path
    except Exception as exc:
        logger.error("Error in task write_complete_orders: %s", exc, exc_info=True)
        raise


@task
def write_pending_orders(pending_orders: List[Dict[str, Any]]) -> str:
    """Write pending order rows to the configured CSV file.

    The task ensures the output directory exists, writes a header row, and then
    writes each pending order record using a fixed field order.

    Args:
        pending_orders: A list of mapped order rows classified as pending.

    Returns:
        str: The filesystem path of the generated CSV file.

    Raises:
        OSError: If the output directory or file cannot be created or written.
        Exception: Re-raises any unexpected exception after logging.
    """
    logger = get_run_logger()
    logger.info("Starting task write_pending_orders")
    try:
        os.makedirs(OUTPUT_DIRECTORY, exist_ok=True)
        output_path = os.path.join(OUTPUT_DIRECTORY, PENDING_ORDERS_FILE)
        fieldnames = ["order_id", "customer_id", "customer_name", "status", "order_date", "total_amount", "currency"]

        with open(output_path, "w", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=fieldnames)
            writer.writeheader()
            for row in pending_orders:
                writer.writerow(row)

        logger.info("Completed task write_pending_orders")
        return output_path
    except Exception as exc:
        logger.error("Error in task write_pending_orders: %s", exc, exc_info=True)
        raise


@task
def notify_on_error(error_message: str) -> None:
    """Send an email notification describing a flow failure.

    This task constructs a plain-text email message and sends it using the
    configured SMTP server. TLS and SMTP authentication are applied when the
    corresponding environment settings are enabled.

    Args:
        error_message: The error text to include in the email body.

    Returns:
        None

    Raises:
        smtplib.SMTPException: If the SMTP operation fails.
        OSError: If a network-level SMTP connection error occurs.
        Exception: Re-raises any unexpected exception after logging.
    """
    logger = get_run_logger()
    logger.info("Starting task notify_on_error")
    try:
        message = EmailMessage()
        message["Subject"] = "Sample_HTTP_To_FlatFile_Integration Failure"
        message["From"] = ERROR_EMAIL_FROM
        message["To"] = ERROR_EMAIL_TO
        message.set_content(error_message)

        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30) as smtp:
            if SMTP_USE_TLS:
                smtp.starttls()
            if SMTP_USERNAME:
                smtp.login(SMTP_USERNAME, SMTP_PASSWORD)
            smtp.send_message(message)

        logger.info("Completed task notify_on_error")
    except Exception as exc:
        logger.error("Error in task notify_on_error: %s", exc, exc_info=True)
        raise


@flow(name="Sample_HTTP_To_FlatFile_Integration")
def Sample_HTTP_To_FlatFile_Integration() -> None:
    """Run the end-to-end HTTP-to-flat-file integration flow.

    The flow orchestrates the following steps:

    1. Retrieve orders from the configured HTTP endpoint.
    2. Flatten the raw order payload into CSV-ready rows.
    3. Split rows into complete and pending groups by status.
    4. Write each group to its corresponding CSV file.

    If any step fails, the flow logs the error, attempts to send an email
    notification, and then re-raises the original exception.

    Returns:
        None

    Raises:
        Exception: Re-raises any exception encountered during flow execution
            after attempting error notification.
    """
    logger = get_run_logger()
    try:
        orders = get_orders_http()
        mapped_rows = map_orders_to_csv(orders)
        complete_orders, pending_orders = check_order_status(mapped_rows)
        write_complete_orders(complete_orders)
        write_pending_orders(pending_orders)
    except Exception as exc:
        logger.error("Error in flow Sample_HTTP_To_FlatFile_Integration: %s", exc, exc_info=True)
        notify_on_error(str(exc))
        raise


if __name__ == "__main__":
    Sample_HTTP_To_FlatFile_Integration()