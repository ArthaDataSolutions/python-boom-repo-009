# Sample_HTTP_To_FlatFile_Integration

## Purpose

`Sample_HTTP_To_FlatFile_Integration` is a Prefect flow that retrieves order data from an HTTP API, normalizes the JSON payload into a flat row structure, separates orders by completion status, and writes the results to two CSV files.

It is designed as a simple HTTP-to-flat-file integration pattern with operational error notification through SMTP.

## Data Flow

1. **Fetch orders from HTTP**
   - The flow calls the configured orders API using `httpx`.
   - The response body is parsed as JSON.
   - Supported payload shapes are normalized into a list of order dictionaries.

2. **Map orders to CSV-ready rows**
   - Raw order objects are flattened into a consistent schema:
     - `order_id`
     - `customer_id`
     - `customer_name`
     - `status`
     - `order_date`
     - `total_amount`
     - `currency`

3. **Split by status**
   - Orders with status `complete` or `completed` are classified as complete.
   - All other statuses are classified as pending.

4. **Write output files**
   - Complete orders are written to `complete_orders.csv`.
   - Pending orders are written to `pending_orders.csv`.

5. **Notify on failure**
   - If any step raises an exception, the flow logs the error and attempts to send an email notification.

## Function Reference

| Name | Type | Description | Returns |
|---|---|---|---|
| `get_orders_http` | Prefect task | Calls the orders API, parses JSON, and normalizes the payload into a list of orders. | `List[Dict[str, Any]]` |
| `map_orders_to_csv` | Prefect task | Flattens raw order objects into CSV-ready dictionaries. | `List[Dict[str, Any]]` |
| `check_order_status` | Prefect task | Splits mapped rows into complete and pending collections based on status. | `Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]` |
| `write_complete_orders` | Prefect task | Writes complete-order rows to the configured CSV file. | `str` |
| `write_pending_orders` | Prefect task | Writes pending-order rows to the configured CSV file. | `str` |
| `notify_on_error` | Prefect task | Sends an SMTP email containing an error message. | `None` |
| `Sample_HTTP_To_FlatFile_Integration` | Prefect flow | Orchestrates the full integration from HTTP retrieval through CSV output and failure notification. | `None` |

## Output Schema

The generated CSV files use the following columns in this order:

1. `order_id`
2. `customer_id`
3. `customer_name`
4. `status`
5. `order_date`
6. `total_amount`
7. `currency`

## Configuration and Environment Variables

The module is configured entirely through environment variables read at import time.

| Variable | Default | Description |
|---|---|---|
| `ORDERS_API_URL` | `https://api.example.com/orders` | URL of the source orders API. |
| `ORDERS_API_METHOD` | `GET` | HTTP method used to call the orders API. |
| `ORDERS_API_CONTENT_TYPE` | `application/json` | Value sent in the `Accept` request header. |
| `OUTPUT_DIRECTORY` | `.` | Directory where CSV files are written. |
| `COMPLETE_ORDERS_FILE` | `complete_orders.csv` | Filename for complete-order output. |
| `PENDING_ORDERS_FILE` | `pending_orders.csv` | Filename for pending-order output. |
| `SMTP_HOST` | `localhost` | SMTP server hostname for failure notifications. |
| `SMTP_PORT` | `25` | SMTP server port. |
| `SMTP_USERNAME` | empty string | SMTP username used when authentication is enabled. |
| `SMTP_PASSWORD` | empty string | SMTP password used with `SMTP_USERNAME`. |
| `SMTP_USE_TLS` | `false` | Enables `starttls()` when set to `true` (case-insensitive). |
| `ERROR_EMAIL_FROM` | `noreply@example.com` | Sender address for failure notifications. |
| `ERROR_EMAIL_TO` | `ops@example.com` | Recipient address for failure notifications. |

## Error Handling

- Each task logs start, completion, and failure events.
- Exceptions are logged with stack traces.
- The flow catches any exception raised by downstream tasks.
- On failure, the flow calls `notify_on_error()` with the exception message and then re-raises the original error.

## Usage Example

### Run as a script

```python
from integration_module import Sample_HTTP_To_FlatFile_Integration

Sample_HTTP_To_FlatFile_Integration()
```

### Example environment configuration

```bash
export ORDERS_API_URL="https://api.example.com/orders"
export ORDERS_API_METHOD="GET"
export ORDERS_API_CONTENT_TYPE="application/json"
export OUTPUT_DIRECTORY="./output"
export COMPLETE_ORDERS_FILE="complete_orders.csv"
export PENDING_ORDERS_FILE="pending_orders.csv"
export SMTP_HOST="smtp.example.com"
export SMTP_PORT="587"
export SMTP_USERNAME="integration-user"
export SMTP_PASSWORD="secret"
export SMTP_USE_TLS="true"
export ERROR_EMAIL_FROM="noreply@example.com"
export ERROR_EMAIL_TO="ops@example.com"
python integration_module.py
```

## Notes

- The module assumes the source API returns JSON.
- A single dictionary payload is treated as a single order record.
- Any status other than `complete` or `completed` is written to the pending file.
- Output paths and network targets are environment-driven, so deployment environments should validate those values appropriately.
