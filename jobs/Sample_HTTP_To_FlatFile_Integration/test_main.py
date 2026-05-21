import importlib
import json
from unittest.mock import MagicMock, mock_open, patch

import pytest


MODULE_NAME = "sample_http_to_flatfile_integration"


@pytest.fixture
def module():
    """Import the target module under test."""
    return importlib.import_module(MODULE_NAME)


@pytest.fixture
def logger_mock():
    """Provide a reusable mocked Prefect logger."""
    return MagicMock()


@pytest.fixture
def sample_orders():
    """Provide representative source order payloads."""
    return [
        {
            "id": "1001",
            "customer_id": "C001",
            "customer": {"first_name": "Jane", "last_name": "Doe"},
            "status": "complete",
            "created_at": "2024-01-01",
            "amount": 10.5,
            "currency": "USD",
        },
        {
            "order_id": "1002",
            "customer_id": "C002",
            "customer_name": "John Smith",
            "status": "pending",
            "order_date": "2024-01-02",
            "total_amount": 20,
            "currency": "EUR",
        },
    ]


@pytest.fixture
def mapped_rows_fixture():
    """Provide representative mapped CSV rows."""
    return [
        {
            "order_id": "1001",
            "customer_id": "C001",
            "customer_name": "Jane Doe",
            "status": "complete",
            "order_date": "2024-01-01",
            "total_amount": 10.5,
            "currency": "USD",
        },
        {
            "order_id": "1002",
            "customer_id": "C002",
            "customer_name": "John Smith",
            "status": "pending",
            "order_date": "2024-01-02",
            "total_amount": 20,
            "currency": "EUR",
        },
    ]


def test_get_orders_http_returns_list_payload(module, logger_mock):
    """get_orders_http should return a list payload unchanged when the API returns a JSON array."""
    response = MagicMock()
    response.text = json.dumps([{"id": 1}, {"id": 2}])
    response.raise_for_status = MagicMock()

    client = MagicMock()
    client.request.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), patch.object(module.httpx, "Client", return_value=client_cm):
        result = module.get_orders_http.fn()

    assert result == [{"id": 1}, {"id": 2}]
    client.request.assert_called_once_with(
        module.ORDERS_API_METHOD,
        module.ORDERS_API_URL,
        headers={"Accept": module.ORDERS_API_CONTENT_TYPE},
    )
    response.raise_for_status.assert_called_once()


def test_get_orders_http_extracts_orders_key_from_dict_payload(module, logger_mock):
    """get_orders_http should extract the orders list when the payload contains an orders key."""
    response = MagicMock()
    response.text = json.dumps({"orders": [{"id": "A1"}]})
    response.raise_for_status = MagicMock()

    client = MagicMock()
    client.request.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), patch.object(module.httpx, "Client", return_value=client_cm):
        result = module.get_orders_http.fn()

    assert result == [{"id": "A1"}]


def test_get_orders_http_extracts_data_key_from_dict_payload(module, logger_mock):
    """get_orders_http should extract the data list when the payload contains a data key."""
    response = MagicMock()
    response.text = json.dumps({"data": [{"id": "B1"}]})
    response.raise_for_status = MagicMock()

    client = MagicMock()
    client.request.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), patch.object(module.httpx, "Client", return_value=client_cm):
        result = module.get_orders_http.fn()

    assert result == [{"id": "B1"}]


def test_get_orders_http_wraps_single_dict_payload_in_list(module, logger_mock):
    """get_orders_http should wrap a single JSON object payload in a list."""
    response = MagicMock()
    response.text = json.dumps({"id": "SINGLE"})
    response.raise_for_status = MagicMock()

    client = MagicMock()
    client.request.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), patch.object(module.httpx, "Client", return_value=client_cm):
        result = module.get_orders_http.fn()

    assert result == [{"id": "SINGLE"}]


def test_get_orders_http_raises_value_error_for_unsupported_payload_structure(module, logger_mock):
    """get_orders_http should raise ValueError when the JSON payload is not a list or dict."""
    response = MagicMock()
    response.text = json.dumps("unexpected")
    response.raise_for_status = MagicMock()

    client = MagicMock()
    client.request.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), patch.object(module.httpx, "Client", return_value=client_cm):
        with pytest.raises(ValueError, match="Unsupported JSON payload structure"):
            module.get_orders_http.fn()

    assert logger_mock.error.called


def test_get_orders_http_propagates_http_error(module, logger_mock):
    """get_orders_http should log and re-raise HTTP client errors from the request."""
    response = MagicMock()
    response.raise_for_status.side_effect = Exception("http failure")

    client = MagicMock()
    client.request.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), patch.object(module.httpx, "Client", return_value=client_cm):
        with pytest.raises(Exception, match="http failure"):
            module.get_orders_http.fn()

    assert logger_mock.error.called


def test_map_orders_to_csv_maps_fields_and_flattens_customer_name(module, logger_mock, sample_orders):
    """map_orders_to_csv should map source fields and flatten nested customer names."""
    with patch.object(module, "get_run_logger", return_value=logger_mock):
        result = module.map_orders_to_csv.fn(sample_orders)

    assert result == [
        {
            "order_id": "1001",
            "customer_id": "C001",
            "customer_name": "Jane Doe",
            "status": "complete",
            "order_date": "2024-01-01",
            "total_amount": 10.5,
            "currency": "USD",
        },
        {
            "order_id": "1002",
            "customer_id": "C002",
            "customer_name": "John Smith",
            "status": "pending",
            "order_date": "2024-01-02",
            "total_amount": 20,
            "currency": "EUR",
        },
    ]


def test_map_orders_to_csv_handles_missing_optional_fields_with_defaults(module, logger_mock):
    """map_orders_to_csv should default missing fields to empty strings."""
    orders = [{"id": "1003", "status": None, "customer": "not-a-dict"}]

    with patch.object(module, "get_run_logger", return_value=logger_mock):
        result = module.map_orders_to_csv.fn(orders)

    assert result == [
        {
            "order_id": "1003",
            "customer_id": "",
            "customer_name": "",
            "status": "None",
            "order_date": "",
            "total_amount": "",
            "currency": "",
        }
    ]


def test_map_orders_to_csv_returns_empty_list_for_empty_input(module, logger_mock):
    """map_orders_to_csv should return an empty list when no orders are provided."""
    with patch.object(module, "get_run_logger", return_value=logger_mock):
        result = module.map_orders_to_csv.fn([])

    assert result == []


def test_map_orders_to_csv_logs_and_reraises_when_order_object_is_invalid(module, logger_mock):
    """map_orders_to_csv should log and re-raise when an order item does not support dict access."""
    with patch.object(module, "get_run_logger", return_value=logger_mock):
        with pytest.raises(AttributeError):
            module.map_orders_to_csv.fn(["not-a-dict"])

    assert logger_mock.error.called


def test_check_order_status_splits_complete_and_pending_orders(module, logger_mock, mapped_rows_fixture):
    """check_order_status should separate completed rows from non-completed rows."""
    with patch.object(module, "get_run_logger", return_value=logger_mock):
        complete, pending = module.check_order_status.fn(mapped_rows_fixture)

    assert complete == [mapped_rows_fixture[0]]
    assert pending == [mapped_rows_fixture[1]]


def test_check_order_status_treats_completed_case_and_whitespace_as_complete(module, logger_mock):
    """check_order_status should normalize case and whitespace for completed statuses."""
    rows = [
        {"status": " Completed "},
        {"status": "complete"},
        {"status": "PENDING"},
    ]

    with patch.object(module, "get_run_logger", return_value=logger_mock):
        complete, pending = module.check_order_status.fn(rows)

    assert complete == [{"status": " Completed "}, {"status": "complete"}]
    assert pending == [{"status": "PENDING"}]


def test_check_order_status_returns_empty_lists_for_empty_input(module, logger_mock):
    """check_order_status should return two empty lists when given no rows."""
    with patch.object(module, "get_run_logger", return_value=logger_mock):
        complete, pending = module.check_order_status.fn([])

    assert complete == []
    assert pending == []


def test_check_order_status_logs_and_reraises_for_invalid_row(module, logger_mock):
    """check_order_status should log and re-raise when a row does not support dict access."""
    with patch.object(module, "get_run_logger", return_value=logger_mock):
        with pytest.raises(AttributeError):
            module.check_order_status.fn(["bad-row"])

    assert logger_mock.error.called


def test_write_complete_orders_writes_csv_and_returns_output_path(module, logger_mock, mapped_rows_fixture):
    """write_complete_orders should create the output directory, write CSV rows, and return the file path."""
    mocked_file = mock_open()
    writer_instance = MagicMock()

    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module.os, "makedirs") as makedirs_mock, \
         patch("builtins.open", mocked_file), \
         patch.object(module.csv, "DictWriter", return_value=writer_instance) as writer_cls:
        result = module.write_complete_orders.fn(mapped_rows_fixture)

    expected_path = module.os.path.join(module.OUTPUT_DIRECTORY, module.COMPLETE_ORDERS_FILE)
    assert result == expected_path
    makedirs_mock.assert_called_once_with(module.OUTPUT_DIRECTORY, exist_ok=True)
    mocked_file.assert_called_once_with(expected_path, "w", newline="", encoding="utf-8")
    writer_cls.assert_called_once()
    writer_instance.writeheader.assert_called_once()
    assert writer_instance.writerow.call_count == len(mapped_rows_fixture)


def test_write_complete_orders_writes_header_only_for_empty_input(module, logger_mock):
    """write_complete_orders should still write a header when there are no complete orders."""
    mocked_file = mock_open()
    writer_instance = MagicMock()

    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module.os, "makedirs"), \
         patch("builtins.open", mocked_file), \
         patch.object(module.csv, "DictWriter", return_value=writer_instance):
        module.write_complete_orders.fn([])

    writer_instance.writeheader.assert_called_once()
    writer_instance.writerow.assert_not_called()


def test_write_complete_orders_logs_and_reraises_file_error(module, logger_mock, mapped_rows_fixture):
    """write_complete_orders should log and re-raise file system errors."""
    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module.os, "makedirs"), \
         patch("builtins.open", side_effect=OSError("disk full")):
        with pytest.raises(OSError, match="disk full"):
            module.write_complete_orders.fn(mapped_rows_fixture)

    assert logger_mock.error.called


def test_write_pending_orders_writes_csv_and_returns_output_path(module, logger_mock, mapped_rows_fixture):
    """write_pending_orders should create the output directory, write CSV rows, and return the file path."""
    mocked_file = mock_open()
    writer_instance = MagicMock()

    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module.os, "makedirs") as makedirs_mock, \
         patch("builtins.open", mocked_file), \
         patch.object(module.csv, "DictWriter", return_value=writer_instance):
        result = module.write_pending_orders.fn(mapped_rows_fixture)

    expected_path = module.os.path.join(module.OUTPUT_DIRECTORY, module.PENDING_ORDERS_FILE)
    assert result == expected_path
    makedirs_mock.assert_called_once_with(module.OUTPUT_DIRECTORY, exist_ok=True)
    mocked_file.assert_called_once_with(expected_path, "w", newline="", encoding="utf-8")
    writer_instance.writeheader.assert_called_once()
    assert writer_instance.writerow.call_count == len(mapped_rows_fixture)


def test_write_pending_orders_logs_and_reraises_file_error(module, logger_mock, mapped_rows_fixture):
    """write_pending_orders should log and re-raise file system errors."""
    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module.os, "makedirs"), \
         patch("builtins.open", side_effect=OSError("permission denied")):
        with pytest.raises(OSError, match="permission denied"):
            module.write_pending_orders.fn(mapped_rows_fixture)

    assert logger_mock.error.called


def test_notify_on_error_sends_email_without_tls_or_login_when_not_configured(module, logger_mock):
    """notify_on_error should send an email and skip TLS/login when those settings are disabled."""
    smtp_instance = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp_instance
    smtp_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module.smtplib, "SMTP", return_value=smtp_cm), \
         patch.object(module, "SMTP_USE_TLS", False), \
         patch.object(module, "SMTP_USERNAME", ""):
        result = module.notify_on_error.fn("something failed")

    assert result is None
    smtp_instance.starttls.assert_not_called()
    smtp_instance.login.assert_not_called()
    smtp_instance.send_message.assert_called_once()
    sent_message = smtp_instance.send_message.call_args[0][0]
    assert sent_message["Subject"] == "Sample_HTTP_To_FlatFile_Integration Failure"
    assert sent_message["From"] == module.ERROR_EMAIL_FROM
    assert sent_message["To"] == module.ERROR_EMAIL_TO
    assert "something failed" in sent_message.get_content()


def test_notify_on_error_uses_tls_and_login_when_configured(module, logger_mock):
    """notify_on_error should start TLS and authenticate when SMTP settings require it."""
    smtp_instance = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp_instance
    smtp_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module.smtplib, "SMTP", return_value=smtp_cm), \
         patch.object(module, "SMTP_USE_TLS", True), \
         patch.object(module, "SMTP_USERNAME", "user1"), \
         patch.object(module, "SMTP_PASSWORD", "pass1"):
        module.notify_on_error.fn("critical error")

    smtp_instance.starttls.assert_called_once()
    smtp_instance.login.assert_called_once_with("user1", "pass1")
    smtp_instance.send_message.assert_called_once()


def test_notify_on_error_logs_and_reraises_smtp_failure(module, logger_mock):
    """notify_on_error should log and re-raise SMTP errors."""
    smtp_instance = MagicMock()
    smtp_instance.send_message.side_effect = RuntimeError("smtp failed")
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp_instance
    smtp_cm.__exit__.return_value = None

    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module.smtplib, "SMTP", return_value=smtp_cm):
        with pytest.raises(RuntimeError, match="smtp failed"):
            module.notify_on_error.fn("boom")

    assert logger_mock.error.called


def test_flow_executes_tasks_in_order_on_success(module, logger_mock):
    """The flow should call each task in sequence and not send an error notification on success."""
    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module, "get_orders_http", return_value=[{"id": 1}]) as get_orders_mock, \
         patch.object(module, "map_orders_to_csv", return_value=[{"order_id": "1", "status": "complete"}]) as map_mock, \
         patch.object(module, "check_order_status", return_value=([{"order_id": "1"}], [])) as check_mock, \
         patch.object(module, "write_complete_orders", return_value="/tmp/complete.csv") as write_complete_mock, \
         patch.object(module, "write_pending_orders", return_value="/tmp/pending.csv") as write_pending_mock, \
         patch.object(module, "notify_on_error") as notify_mock:
        result = module.Sample_HTTP_To_FlatFile_Integration.fn()

    assert result is None
    get_orders_mock.assert_called_once_with()
    map_mock.assert_called_once_with([{"id": 1}])
    check_mock.assert_called_once_with([{"order_id": "1", "status": "complete"}])
    write_complete_mock.assert_called_once_with([{"order_id": "1"}])
    write_pending_mock.assert_called_once_with([])
    notify_mock.assert_not_called()


def test_flow_notifies_and_reraises_when_a_task_fails(module, logger_mock):
    """The flow should send an error notification and re-raise when any task raises an exception."""
    with patch.object(module, "get_run_logger", return_value=logger_mock), \
         patch.object(module, "get_orders_http", side_effect=ValueError("api unavailable")), \
         patch.object(module, "notify_on_error") as notify_mock:
        with pytest.raises(ValueError, match="api unavailable"):
            module.Sample_HTTP_To_FlatFile_Integration.fn()

    notify_mock.assert_called_once_with("api unavailable")
    assert logger_mock.error.called
