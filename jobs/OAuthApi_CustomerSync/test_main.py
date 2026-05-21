import importlib
from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock

import pandas as pd
import pytest

MODULE_NAME = "OAuthApi_CustomerSync"
mod = importlib.import_module(MODULE_NAME)


class DummyLogger:
    def info(self, *args, **kwargs):
        pass

    def error(self, *args, **kwargs):
        pass


@pytest.fixture(autouse=True)
def reset_oauth_cache_and_logger(monkeypatch):
    """Reset shared token cache and stub logger for every test."""
    mod._oauth_token_cache["access_token"] = None
    mod._oauth_token_cache["token_type"] = None
    mod._oauth_token_cache["expires_at"] = None
    monkeypatch.setattr(mod, "get_run_logger", lambda: DummyLogger())


@pytest.fixture
def mock_engine(monkeypatch):
    """Provide a mocked SQLAlchemy engine and connection context."""
    engine = MagicMock()
    connection = MagicMock()
    begin_cm = MagicMock()
    begin_cm.__enter__.return_value = connection
    begin_cm.__exit__.return_value = False
    engine.begin.return_value = begin_cm
    monkeypatch.setattr(mod, "create_engine", MagicMock(return_value=engine))
    return engine, connection


@pytest.fixture
def mock_http_client(monkeypatch):
    """Provide a mocked httpx client context manager."""
    client = MagicMock()
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = False
    httpx_client_ctor = MagicMock(return_value=client_cm)
    monkeypatch.setattr(mod.httpx, "Client", httpx_client_ctor)
    return httpx_client_ctor, client


@pytest.fixture
def mock_smtp(monkeypatch):
    """Provide a mocked SMTP context manager."""
    smtp = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp
    smtp_cm.__exit__.return_value = False
    smtp_ctor = MagicMock(return_value=smtp_cm)
    monkeypatch.setattr(mod.smtplib, "SMTP", smtp_ctor)
    return smtp_ctor, smtp


def test_get_database_engine_returns_engine(monkeypatch):
    """get_database_engine should create and return a SQLAlchemy engine."""
    engine = MagicMock()
    create_engine_mock = MagicMock(return_value=engine)
    monkeypatch.setattr(mod, "create_engine", create_engine_mock)

    result = mod.get_database_engine.fn()

    assert result is engine
    create_engine_mock.assert_called_once_with(mod.DB_URL, future=True)


def test_get_database_engine_raises_when_create_engine_fails(monkeypatch):
    """get_database_engine should re-raise engine creation errors."""
    monkeypatch.setattr(mod, "create_engine", MagicMock(side_effect=Exception("db down")))

    with pytest.raises(Exception, match="db down"):
        mod.get_database_engine.fn()


def test_get_last_run_watermark_returns_existing_timestamp_as_utc_z(mock_engine):
    """get_last_run_watermark should return stored timestamp normalized to UTC Z format."""
    _, connection = mock_engine
    stored_dt = datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    fetch_result = MagicMock()
    fetch_result.fetchone.return_value = (stored_dt,)
    connection.execute.side_effect = [MagicMock(), fetch_result]

    result = mod.get_last_run_watermark.fn()

    assert result == "2024-01-02T03:04:05Z"
    assert connection.execute.call_count == 2


def test_get_last_run_watermark_returns_default_when_no_row_found(mock_engine, monkeypatch):
    """get_last_run_watermark should return default watermark when no record exists."""
    monkeypatch.setattr(mod, "DEFAULT_LAST_RUN", "2000-01-01T00:00:00Z")
    _, connection = mock_engine
    fetch_result = MagicMock()
    fetch_result.fetchone.return_value = None
    connection.execute.side_effect = [MagicMock(), fetch_result]

    result = mod.get_last_run_watermark.fn()

    assert result == "2000-01-01T00:00:00Z"


def test_get_last_run_watermark_returns_string_value_when_not_datetime(mock_engine):
    """get_last_run_watermark should stringify non-datetime database values."""
    _, connection = mock_engine
    fetch_result = MagicMock()
    fetch_result.fetchone.return_value = ("2024-05-01 10:00:00",)
    connection.execute.side_effect = [MagicMock(), fetch_result]

    result = mod.get_last_run_watermark.fn()

    assert result == "2024-05-01 10:00:00"


def test_get_last_run_watermark_raises_when_database_query_fails(monkeypatch):
    """get_last_run_watermark should re-raise database exceptions."""
    engine = MagicMock()
    begin_cm = MagicMock()
    begin_cm.__enter__.side_effect = Exception("query failed")
    engine.begin.return_value = begin_cm
    monkeypatch.setattr(mod, "create_engine", MagicMock(return_value=engine))

    with pytest.raises(Exception, match="query failed"):
        mod.get_last_run_watermark.fn()


def test_build_token_request_body_includes_scope_when_present(monkeypatch):
    """build_token_request_body should include OAuth scope when configured."""
    monkeypatch.setattr(mod, "OAUTH_CLIENT_ID", "client-id")
    monkeypatch.setattr(mod, "OAUTH_CLIENT_SECRET", "client-secret")
    monkeypatch.setattr(mod, "OAUTH_SCOPE", "customers.read")

    result = mod.build_token_request_body.fn()

    assert result == {
        "grant_type": "client_credentials",
        "client_id": "client-id",
        "client_secret": "client-secret",
        "scope": "customers.read",
    }


def test_build_token_request_body_omits_scope_when_blank(monkeypatch):
    """build_token_request_body should omit scope when not configured."""
    monkeypatch.setattr(mod, "OAUTH_CLIENT_ID", "client-id")
    monkeypatch.setattr(mod, "OAUTH_CLIENT_SECRET", "client-secret")
    monkeypatch.setattr(mod, "OAUTH_SCOPE", "")

    result = mod.build_token_request_body.fn()

    assert result == {
        "grant_type": "client_credentials",
        "client_id": "client-id",
        "client_secret": "client-secret",
    }
    assert "scope" not in result


def test_request_oauth_token_returns_cached_token_when_not_expiring_soon(monkeypatch):
    """request_oauth_token should use cached token when it remains valid beyond the buffer."""
    future_expiry = datetime.now(timezone.utc).timestamp() + 600
    mod._oauth_token_cache.update(
        {"access_token": "cached-token", "token_type": "Bearer", "expires_at": future_expiry}
    )
    client_ctor = MagicMock()
    monkeypatch.setattr(mod.httpx, "Client", client_ctor)

    result = mod.request_oauth_token.fn({"grant_type": "client_credentials"})

    assert result["access_token"] == "cached-token"
    assert result["token_type"] == "Bearer"
    assert result["expires_at"] == future_expiry
    client_ctor.assert_not_called()


def test_request_oauth_token_requests_new_token_and_updates_cache(mock_http_client, monkeypatch):
    """request_oauth_token should call token endpoint and cache the returned token."""
    client_ctor, client = mock_http_client
    monkeypatch.setattr(mod, "OAUTH_TOKEN_URL", "https://auth.example.com/token")
    response = MagicMock()
    response.json.return_value = {
        "access_token": "new-token",
        "token_type": "Bearer",
        "expires_in": 1200,
    }
    response.raise_for_status.return_value = None
    client.post.return_value = response

    result = mod.request_oauth_token.fn({"grant_type": "client_credentials"})

    assert result["access_token"] == "new-token"
    assert result["token_type"] == "Bearer"
    assert result["raw_response"]["expires_in"] == 1200
    assert mod._oauth_token_cache["access_token"] == "new-token"
    client.post.assert_called_once()
    called_url = client.post.call_args.args[0]
    assert called_url == "https://auth.example.com/token"
    client_ctor.assert_called_once()


def test_request_oauth_token_defaults_token_type_and_expiry_when_missing(mock_http_client):
    """request_oauth_token should apply default token_type and expires_in when absent."""
    _, client = mock_http_client
    response = MagicMock()
    response.json.return_value = {"access_token": "token-only"}
    response.raise_for_status.return_value = None
    client.post.return_value = response

    result = mod.request_oauth_token.fn({"grant_type": "client_credentials"})

    assert result["access_token"] == "token-only"
    assert result["token_type"] == "Bearer"
    assert isinstance(result["expires_at"], float)


def test_request_oauth_token_raises_when_http_call_fails(mock_http_client):
    """request_oauth_token should re-raise HTTP errors from the token request."""
    _, client = mock_http_client
    client.post.side_effect = Exception("network error")

    with pytest.raises(Exception, match="network error"):
        mod.request_oauth_token.fn({"grant_type": "client_credentials"})


def test_extract_access_token_from_response_returns_token():
    """extract_access_token_from_response should return the access token value."""
    result = mod.extract_access_token_from_response.fn({"access_token": "abc123"})
    assert result == "abc123"


def test_extract_access_token_from_response_returns_empty_string_when_missing():
    """extract_access_token_from_response should return empty string when token is absent."""
    result = mod.extract_access_token_from_response.fn({"token_type": "Bearer"})
    assert result == ""


def test_send_email_notification_sends_message_without_tls_or_login(mock_smtp, monkeypatch):
    """send_email_notification should send an email to parsed recipients without auth when not configured."""
    smtp_ctor, smtp = mock_smtp
    monkeypatch.setattr(mod, "MAIL_FROM", "noreply@example.com")
    monkeypatch.setattr(mod, "SMTP_USE_TLS", False)
    monkeypatch.setattr(mod, "SMTP_USERNAME", "")

    mod.send_email_notification.fn("Subject", "Body", "a@example.com, b@example.com")

    smtp_ctor.assert_called_once_with(mod.SMTP_HOST, mod.SMTP_PORT, timeout=30)
    smtp.starttls.assert_not_called()
    smtp.login.assert_not_called()
    smtp.send_message.assert_called_once()
    message = smtp.send_message.call_args.args[0]
    assert message["From"] == "noreply@example.com"
    assert message["To"] == "a@example.com, b@example.com"
    assert message["Subject"] == "Subject"


def test_send_email_notification_uses_tls_and_login_when_configured(mock_smtp, monkeypatch):
    """send_email_notification should start TLS and login when SMTP auth is configured."""
    _, smtp = mock_smtp
    monkeypatch.setattr(mod, "SMTP_USE_TLS", True)
    monkeypatch.setattr(mod, "SMTP_USERNAME", "user")
    monkeypatch.setattr(mod, "SMTP_PASSWORD", "pass")

    mod.send_email_notification.fn("Subject", "Body", "a@example.com")

    smtp.starttls.assert_called_once()
    smtp.login.assert_called_once_with("user", "pass")
    smtp.send_message.assert_called_once()


def test_send_email_notification_returns_without_sending_when_no_recipients(mock_smtp):
    """send_email_notification should no-op when recipients string is empty or whitespace."""
    smtp_ctor, smtp = mock_smtp

    mod.send_email_notification.fn("Subject", "Body", " ,  ")

    smtp_ctor.assert_not_called()
    smtp.send_message.assert_not_called()


def test_send_email_notification_raises_when_smtp_fails(mock_smtp):
    """send_email_notification should re-raise SMTP errors."""
    _, smtp = mock_smtp
    smtp.send_message.side_effect = Exception("smtp failure")

    with pytest.raises(Exception, match="smtp failure"):
        mod.send_email_notification.fn("Subject", "Body", "a@example.com")


def test_get_customers_returns_single_page_from_dict_customers_key(mock_http_client, monkeypatch):
    """get_customers should return customers from a single-page dict payload."""
    _, client = mock_http_client
    monkeypatch.setattr(mod, "CRM_BASE_URL", "https://crm.example.com")
    monkeypatch.setattr(mod, "CRM_CUSTOMERS_PATH", "/v1/customers")
    response = MagicMock()
    response.raise_for_status.return_value = None
    response.json.return_value = {"customers": [{"id": 1}, {"id": 2}]}
    client.get.return_value = response

    result = mod.get_customers.fn("token", "2024-01-01T00:00:00Z")

    assert result == [{"id": 1}, {"id": 2}]
    client.get.assert_called_once()
    assert client.get.call_args.kwargs["params"] == {"updatedSince": "2024-01-01T00:00:00Z"}


def test_get_customers_follows_pagination_and_handles_relative_next_link(mock_http_client, monkeypatch):
    """get_customers should follow paginated next links and append all customer records."""
    _, client = mock_http_client
    monkeypatch.setattr(mod, "CRM_BASE_URL", "https://crm.example.com")
    monkeypatch.setattr(mod, "CRM_CUSTOMERS_PATH", "/v1/customers")

    response1 = MagicMock()
    response1.raise_for_status.return_value = None
    response1.json.return_value = {"data": [{"id": 1}], "next": "/v1/customers?page=2"}

    response2 = MagicMock()
    response2.raise_for_status.return_value = None
    response2.json.return_value = {"items": [{"id": 2}], "nextPageUrl": None}

    client.get.side_effect = [response1, response2]

    result = mod.get_customers.fn("token", "2024-01-01T00:00:00Z")

    assert result == [{"id": 1}, {"id": 2}]
    assert client.get.call_count == 2
    first_call = client.get.call_args_list[0]
    second_call = client.get.call_args_list[1]
    assert first_call.args[0] == "https://crm.example.com/v1/customers"
    assert first_call.kwargs["params"] == {"updatedSince": "2024-01-01T00:00:00Z"}
    assert second_call.args[0] == "https://crm.example.com/v1/customers?page=2"
    assert second_call.kwargs["params"] is None


def test_get_customers_handles_list_payload(mock_http_client):
    """get_customers should accept a top-level list payload."""
    _, client = mock_http_client
    response = MagicMock()
    response.raise_for_status.return_value = None
    response.json.return_value = [{"id": 1}, {"id": 2}]
    client.get.return_value = response

    result = mod.get_customers.fn("token", "2024-01-01T00:00:00Z")

    assert result == [{"id": 1}, {"id": 2}]


def test_get_customers_returns_empty_list_for_unexpected_payload_type(mock_http_client):
    """get_customers should return an empty list when payload type is unsupported."""
    _, client = mock_http_client
    response = MagicMock()
    response.raise_for_status.return_value = None
    response.json.return_value = "unexpected"
    client.get.return_value = response

    result = mod.get_customers.fn("token", "2024-01-01T00:00:00Z")

    assert result == []


def test_get_customers_raises_when_http_error_occurs(mock_http_client):
    """get_customers should re-raise HTTP client errors."""
    _, client = mock_http_client
    client.get.side_effect = Exception("api unavailable")

    with pytest.raises(Exception, match="api unavailable"):
        mod.get_customers.fn("token", "2024-01-01T00:00:00Z")


def test_parse_customer_pages_to_profile_returns_deep_copied_payload():
    """parse_customer_pages_to_profile should return JSON-serializable copied customer payload."""
    payload = [{"id": 1, "nested": {"a": 1}}]

    result = mod.parse_customer_pages_to_profile.fn(payload)

    assert result == payload
    assert result is not payload
    assert result[0] is not payload[0]


def test_parse_customer_pages_to_profile_raises_for_non_serializable_input():
    """parse_customer_pages_to_profile should re-raise JSON serialization errors."""
    payload = [{"bad": {1, 2, 3}}]

    with pytest.raises(TypeError):
        mod.parse_customer_pages_to_profile.fn(payload)


def test_map_customer_to_warehouse_maps_and_deduplicates_records(monkeypatch):
    """map_customer_to_warehouse should flatten fields and keep the last duplicate customer_id."""
    fixed_now = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    class FixedDateTime:
        @staticmethod
        def now(tz=None):
            return fixed_now

    monkeypatch.setattr(mod, "datetime", FixedDateTime)
    customers = [
        {
            "id": "1",
            "customerNumber": "C001",
            "name": "Old Name",
            "email": "old@example.com",
            "phone": "111",
            "status": "active",
            "address": {"line1": "123 Main", "city": "Austin", "state": "TX", "postalCode": "78701", "country": "US"},
            "updatedAt": "2024-01-01T00:00:00Z",
        },
        {
            "id": "1",
            "customer_number": "C001-NEW",
            "firstName": "Jane",
            "lastName": "Doe",
            "email": "jane@example.com",
            "phone": "222",
            "status": "inactive",
            "address": {"address1": "456 Elm", "address2": "Suite 9", "city": "Dallas", "state": "TX", "zip": "75001", "country": "US"},
            "lastModifiedDate": "2024-01-02T00:00:00Z",
        },
    ]

    df = mod.map_customer_to_warehouse.fn(customers)

    assert isinstance(df, pd.DataFrame)
    assert len(df) == 1
    row = df.iloc[0].to_dict()
    assert row["customer_id"] == "1"
    assert row["customer_number"] == "C001-NEW"
    assert row["full_name"] == "Jane Doe"
    assert row["address_line_1"] == "456 Elm"
    assert row["address_line_2"] == "Suite 9"
    assert row["postal_code"] == "75001"
    assert row["source_updated_at"] == "2024-01-02T00:00:00Z"
    assert row["ingested_at"] == fixed_now


def test_map_customer_to_warehouse_returns_empty_dataframe_for_no_customers():
    """map_customer_to_warehouse should return an empty DataFrame for empty input."""
    df = mod.map_customer_to_warehouse.fn([])
    assert isinstance(df, pd.DataFrame)
    assert df.empty


def test_map_customer_to_warehouse_raises_when_customer_is_not_mapping():
    """map_customer_to_warehouse should re-raise errors for invalid customer objects."""
    with pytest.raises(Exception):
        mod.map_customer_to_warehouse.fn([None])


def test_upsert_into_dim_customer_returns_zero_for_empty_dataframe(monkeypatch):
    """upsert_into_dim_customer should skip database work for empty DataFrame."""
    create_engine_mock = MagicMock()
    monkeypatch.setattr(mod, "create_engine", create_engine_mock)

    result = mod.upsert_into_dim_customer.fn(pd.DataFrame())

    assert result == 0
    create_engine_mock.assert_not_called()


def test_upsert_into_dim_customer_executes_upsert_and_returns_row_count(mock_engine):
    """upsert_into_dim_customer should execute bulk upsert and return inserted record count."""
    engine, connection = mock_engine
    df = pd.DataFrame(
        [
            {
                "customer_id": "1",
                "customer_number": "C001",
                "full_name": "Jane Doe",
                "email": "jane@example.com",
                "phone": "123",
                "status": "active",
                "address_line_1": "123 Main",
                "address_line_2": None,
                "city": "Austin",
                "state": "TX",
                "postal_code": "78701",
                "country": "US",
                "source_updated_at": "2024-01-01T00:00:00Z",
                "ingested_at": datetime.now(timezone.utc),
            }
        ]
    )

    result = mod.upsert_into_dim_customer.fn(df)

    assert result == 1
    mod.create_engine.assert_called_once_with(mod.DB_URL, future=True)
    connection.execute.assert_called_once()
    sql_arg, records_arg = connection.execute.call_args.args
    assert "INSERT INTO dw.dim_customer" in str(sql_arg)
    assert records_arg[0]["customer_id"] == "1"
    assert engine.begin.called


def test_upsert_into_dim_customer_raises_when_database_write_fails(monkeypatch):
    """upsert_into_dim_customer should re-raise database write failures."""
    engine = MagicMock()
    connection = MagicMock()
    connection.execute.side_effect = Exception("write failed")
    begin_cm = MagicMock()
    begin_cm.__enter__.return_value = connection
    begin_cm.__exit__.return_value = False
    engine.begin.return_value = begin_cm
    monkeypatch.setattr(mod, "create_engine", MagicMock(return_value=engine))
    df = pd.DataFrame([{"customer_id": "1"}])

    with pytest.raises(Exception, match="write failed"):
        mod.upsert_into_dim_customer.fn(df)


def test_persist_watermark_uses_latest_customer_timestamp_and_upserts(mock_engine, monkeypatch):
    """persist_watermark should persist the max updated timestamp from customers."""
    _, connection = mock_engine
    monkeypatch.setattr(mod, "WATERMARK_TABLE", "etl_watermarks")
    monkeypatch.setattr(mod, "WATERMARK_PROCESS_NAME", "OAuthApi_CustomerSync")
    customers = [
        {"updatedAt": "2024-01-01T00:00:00Z"},
        {"lastModifiedDate": "2024-01-03T00:00:00Z"},
        {"updatedAt": "2024-01-02T00:00:00Z"},
    ]

    result = mod.persist_watermark.fn(customers)

    assert result == "2024-01-03T00:00:00Z"
    assert connection.execute.call_count == 2
    params = connection.execute.call_args_list[1].args[1]
    assert params["process_name"] == "OAuthApi_CustomerSync"
    assert params["last_run"] == "2024-01-03T00:00:00Z"


def test_persist_watermark_uses_current_time_when_no_customer_timestamps(mock_engine, monkeypatch):
    """persist_watermark should use current UTC time when no timestamps are present."""
    fixed_now = datetime(2024, 2, 2, 2, 2, 2, tzinfo=timezone.utc)

    class FixedDateTime:
        @staticmethod
        def now(tz=None):
            return fixed_now

    monkeypatch.setattr(mod, "datetime", FixedDateTime)

    result = mod.persist_watermark.fn([{"id": 1}, {"id": 2}])

    assert result == "2024-02-02T02:02:02Z"


def test_persist_watermark_raises_when_database_write_fails(monkeypatch):
    """persist_watermark should re-raise database exceptions."""
    engine = MagicMock()
    connection = MagicMock()
    connection.execute.side_effect = [MagicMock(), Exception("watermark write failed")]
    begin_cm = MagicMock()
    begin_cm.__enter__.return_value = connection
    begin_cm.__exit__.return_value = False
    engine.begin.return_value = begin_cm
    monkeypatch.setattr(mod, "create_engine", MagicMock(return_value=engine))

    with pytest.raises(Exception):
        mod.persist_watermark.fn([{"updatedAt": "2024-01-01T00:00:00Z"}])


def test_send_run_summary_submits_email_when_summary_recipients_configured(monkeypatch):
    """send_run_summary should submit an email notification when summary recipients are configured."""
    monkeypatch.setattr(mod, "SUMMARY_RECIPIENTS", "ops@example.com")
    submit_mock = MagicMock()
    monkeypatch.setattr(mod.send_email_notification, "submit", submit_mock)

    mod.send_run_summary.fn(5, "2024-01-01T00:00:00Z")

    submit_mock.assert_called_once_with(
        subject="OAuthApi_CustomerSync Run Summary",
        body="CRM customer sync complete. Rows upserted: 5. Watermark: 2024-01-01T00:00:00Z",
        recipients="ops@example.com",
    )


def test_send_run_summary_does_not_send_email_when_no_summary_recipients(monkeypatch):
    """send_run_summary should not submit email when summary recipients are blank."""
    monkeypatch.setattr(mod, "SUMMARY_RECIPIENTS", "   ")
    submit_mock = MagicMock()
    monkeypatch.setattr(mod.send_email_notification, "submit", submit_mock)

    mod.send_run_summary.fn(1, "2024-01-01T00:00:00Z")

    submit_mock.assert_not_called()


def test_send_run_summary_raises_when_submit_fails(monkeypatch):
    """send_run_summary should re-raise notification submission errors."""
    monkeypatch.setattr(mod, "SUMMARY_RECIPIENTS", "ops@example.com")
    submit_mock = MagicMock(side_effect=Exception("submit failed"))
    monkeypatch.setattr(mod.send_email_notification, "submit", submit_mock)

    with pytest.raises(Exception, match="submit failed"):
        mod.send_run_summary.fn(1, "2024-01-01T00:00:00Z")


def test_flow_executes_happy_path_in_order(monkeypatch):
    """OAuthApi_CustomerSync flow should orchestrate all tasks in the expected sequence."""
    calls = []
    parsed_customers = [{"id": "1", "updatedAt": "2024-01-01T00:00:00Z"}]
    customer_df = pd.DataFrame([{"customer_id": "1"}])

    monkeypatch.setattr(mod, "get_last_run_watermark", MagicMock(side_effect=lambda: calls.append("last_run") or "2024-01-01T00:00:00Z"))
    monkeypatch.setattr(mod, "build_token_request_body", MagicMock(side_effect=lambda: calls.append("build_body") or {"grant_type": "client_credentials"}))
    monkeypatch.setattr(mod, "request_oauth_token", MagicMock(side_effect=lambda body: calls.append(("request_token", body)) or {"access_token": "token"}))
    monkeypatch.setattr(mod, "extract_access_token_from_response", MagicMock(side_effect=lambda resp: calls.append(("extract_token", resp)) or "token"))
    monkeypatch.setattr(mod, "get_customers", MagicMock(side_effect=lambda token, last_run: calls.append(("get_customers", token, last_run)) or parsed_customers))
    monkeypatch.setattr(mod, "parse_customer_pages_to_profile", MagicMock(side_effect=lambda payload: calls.append(("parse", payload)) or parsed_customers))
    monkeypatch.setattr(mod, "map_customer_to_warehouse", MagicMock(side_effect=lambda customers: calls.append(("map", customers)) or customer_df))
    monkeypatch.setattr(mod, "upsert_into_dim_customer", MagicMock(side_effect=lambda df: calls.append(("upsert", df)) or 1))
    monkeypatch.setattr(mod, "persist_watermark", MagicMock(side_effect=lambda customers: calls.append(("persist", customers)) or "2024-01-01T00:00:00Z"))
    monkeypatch.setattr(mod, "send_run_summary", MagicMock(side_effect=lambda rows, watermark: calls.append(("summary", rows, watermark)) or None))
    monkeypatch.setattr(mod, "send_email_notification", MagicMock())

    result = mod.OAuthApi_CustomerSync()

    assert result is None
    assert calls[0] == "last_run"
    assert calls[1] == "build_body"
    assert calls[-1] == ("summary", 1, "2024-01-01T00:00:00Z")
    mod.send_email_notification.assert_not_called()


def test_flow_sends_alert_and_raises_when_access_token_missing(monkeypatch):
    """OAuthApi_CustomerSync flow should alert and abort when OAuth token extraction returns empty."""
    monkeypatch.setattr(mod, "AUTH_FAILURE_RECIPIENTS", "alerts@example.com")
    monkeypatch.setattr(mod, "get_last_run_watermark", MagicMock(return_value="2024-01-01T00:00:00Z"))
    monkeypatch.setattr(mod, "build_token_request_body", MagicMock(return_value={"grant_type": "client_credentials"}))
    monkeypatch.setattr(mod, "request_oauth_token", MagicMock(return_value={"access_token": None}))
    monkeypatch.setattr(mod, "extract_access_token_from_response", MagicMock(return_value=""))
    monkeypatch.setattr(mod, "send_email_notification", MagicMock())
    monkeypatch.setattr(mod, "get_customers", MagicMock())

    with pytest.raises(RuntimeError, match="Failed to acquire CRM OAuth token"):
        mod.OAuthApi_CustomerSync()

    mod.send_email_notification.assert_called_once_with(
        subject="Alert: OAuth Token Failed",
        body="Failed to acquire CRM OAuth token; customer sync aborted.",
        recipients="alerts@example.com",
    )
    mod.get_customers.assert_not_called()


def test_flow_propagates_downstream_exception_after_token_acquired(monkeypatch):
    """OAuthApi_CustomerSync flow should propagate downstream task exceptions."""
    monkeypatch.setattr(mod, "get_last_run_watermark", MagicMock(return_value="2024-01-01T00:00:00Z"))
    monkeypatch.setattr(mod, "build_token_request_body", MagicMock(return_value={"grant_type": "client_credentials"}))
    monkeypatch.setattr(mod, "request_oauth_token", MagicMock(return_value={"access_token": "token"}))
    monkeypatch.setattr(mod, "extract_access_token_from_response", MagicMock(return_value="token"))
    monkeypatch.setattr(mod, "get_customers", MagicMock(side_effect=Exception("crm failure")))

    with pytest.raises(Exception, match="crm failure"):
        mod.OAuthApi_CustomerSync()
