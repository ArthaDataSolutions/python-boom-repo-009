import importlib
import json
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from lxml import etree


MODULE_NAME = "json_to_xml_order_intake"


def _load_module():
    if MODULE_NAME in sys.modules:
        return sys.modules[MODULE_NAME]

    current = Path(__file__).resolve().parent
    candidates = [
        current / f"{MODULE_NAME}.py",
        current.parent / f"{MODULE_NAME}.py",
        Path.cwd() / f"{MODULE_NAME}.py",
    ]
    for candidate in candidates:
        if candidate.exists():
            spec = importlib.util.spec_from_file_location(MODULE_NAME, candidate)
            module = importlib.util.module_from_spec(spec)
            sys.modules[MODULE_NAME] = module
            assert spec.loader is not None
            spec.loader.exec_module(module)
            return module

    return importlib.import_module(MODULE_NAME)


mod = _load_module()


@pytest.fixture
def sample_order():
    return {
        "orderId": "ORD-100",
        "orderDate": "2025-01-01T00:00:00Z",
        "currency": "USD",
        "customer": {"customerId": "CUST-1", "name": "Acme Corp"},
        "shippingAddress": {
            "addressId": "SHIP-1",
            "name": "Warehouse",
            "street": "1 Main St",
            "city": "Metropolis",
            "state": "NY",
            "postalCode": "10001",
            "country": "US",
        },
        "billingAddress": {
            "addressId": "BILL-1",
            "name": "Accounts Payable",
            "street": "2 Main St",
            "city": "Metropolis",
            "state": "NY",
            "postalCode": "10002",
            "country": "US",
        },
        "items": [
            {
                "lineNumber": "1",
                "sku": "ABC123",
                "description": "Widget",
                "quantity": 2,
                "unitPrice": 10.5,
                "uom": "EA",
                "classification": "12345678",
            },
            {
                "lineNumber": "2",
                "supplierPartId": "XYZ999",
                "description": "Gadget",
                "quantity": 1,
                "unitPrice": 5,
                "uom": "EA",
            },
        ],
    }


@pytest.fixture
def correlation_properties():
    return {"correlation_id": "corr-123"}


@pytest.fixture
def mock_logger():
    return MagicMock()


@pytest.fixture(autouse=True)
def clear_oauth_cache():
    mod._oauth_token_cache.clear()
    yield
    mod._oauth_token_cache.clear()


def test_set_correlation_properties_returns_uuid_and_payload_length(mock_logger):
    """set_correlation_properties returns a correlation id and correct payload length."""
    with patch.object(mod, "get_run_logger", return_value=mock_logger), patch.object(mod.uuid, "uuid4", return_value="fixed-uuid"):
        result = mod.set_correlation_properties.fn('{"a":1}')

    assert result == {"correlation_id": "fixed-uuid", "raw_payload_length": 7}
    mock_logger.info.assert_any_call("Starting task: set_correlation_properties")
    mock_logger.info.assert_any_call("Completed task: set_correlation_properties")


def test_set_correlation_properties_handles_none_like_empty_string(mock_logger):
    """set_correlation_properties treats falsy payload as zero length."""
    with patch.object(mod, "get_run_logger", return_value=mock_logger), patch.object(mod.uuid, "uuid4", return_value="fixed-uuid"):
        result = mod.set_correlation_properties.fn("")

    assert result["raw_payload_length"] == 0
    assert result["correlation_id"] == "fixed-uuid"


def test_parse_inbound_json_returns_dict_for_valid_json(mock_logger, sample_order):
    """parse_inbound_json parses valid JSON text into a dictionary."""
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        result = mod.parse_inbound_json.fn(json.dumps(sample_order))

    assert result == sample_order
    mock_logger.info.assert_any_call("Completed task: parse_inbound_json")


def test_parse_inbound_json_raises_for_invalid_json(mock_logger):
    """parse_inbound_json raises when JSON is malformed."""
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        with pytest.raises(json.JSONDecodeError):
            mod.parse_inbound_json.fn("{bad json")

    mock_logger.error.assert_called()


def test_map_json_order_to_cxml_builds_expected_xml_structure(mock_logger, sample_order, correlation_properties):
    """map_json_order_to_cxml creates cXML with header, totals, and line items."""
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        cxml = mod.map_json_order_to_cxml.fn(sample_order, correlation_properties)

    root = etree.fromstring(cxml.encode("utf-8"))
    assert root.tag == "cXML"
    assert root.attrib["payloadID"] == "corr-123@acmecorp.com"
    assert root.find("./Header/From/Credential/Identity").text == mod.CXML_FROM_IDENTITY
    assert root.find("./Header/To/Credential/Identity").text == mod.CXML_TO_IDENTITY
    assert root.find("./Request/OrderRequest/OrderRequestHeader").attrib["orderID"] == "ORD-100"
    assert root.find("./Request/OrderRequest/OrderRequestHeader/Total/Money").text == "26.00"
    item_out_nodes = root.findall("./Request/OrderRequest/ItemOut")
    assert len(item_out_nodes) == 2
    assert item_out_nodes[0].attrib["quantity"] == "2"
    assert item_out_nodes[0].find("./ItemID/SupplierPartID").text == "ABC123"
    assert item_out_nodes[1].find("./ItemID/SupplierPartID").text == "XYZ999"


def test_map_json_order_to_cxml_uses_defaults_when_optional_fields_missing(mock_logger, correlation_properties):
    """map_json_order_to_cxml falls back to defaults for missing order and item fields."""
    order = {
        "id": None,
        "items": [{"quantity": None, "unitPrice": None}],
    }
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        cxml = mod.map_json_order_to_cxml.fn(order, correlation_properties)

    root = etree.fromstring(cxml.encode("utf-8"))
    header = root.find("./Request/OrderRequest/OrderRequestHeader")
    assert header.attrib["orderID"] == "corr-123"
    assert header.find("./Total/Money").text == "0.00"
    item = root.find("./Request/OrderRequest/ItemOut")
    assert item.attrib["quantity"] == "0"
    assert item.attrib["lineNumber"] == "1"
    assert item.find("./ItemID/SupplierPartID").text == "UNKNOWN"
    assert item.find("./ItemDetail/Description").text == "No Description"
    assert item.find("./ItemDetail/UnitOfMeasure").text == "EA"


def test_map_json_order_to_cxml_raises_when_correlation_id_missing(mock_logger, sample_order):
    """map_json_order_to_cxml raises KeyError when correlation id is absent."""
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        with pytest.raises(KeyError):
            mod.map_json_order_to_cxml.fn(sample_order, {})

    mock_logger.error.assert_called()


def test_get_oauth_token_returns_cached_token_without_http_call():
    """_get_oauth_token returns cached access token when available."""
    mod._oauth_token_cache["access_token"] = "cached-token"

    with patch.object(mod.httpx, "Client") as client_cls:
        result = mod._get_oauth_token()

    assert result == "cached-token"
    client_cls.assert_not_called()


def test_get_oauth_token_fetches_and_caches_token():
    """_get_oauth_token requests a token and stores access and refresh tokens."""
    response = MagicMock()
    response.json.return_value = {"access_token": "new-token", "refresh_token": "refresh-1"}
    response.raise_for_status.return_value = None
    client = MagicMock()
    client.post.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(mod.httpx, "Client", return_value=client_cm):
        result = mod._get_oauth_token()

    assert result == "new-token"
    assert mod._oauth_token_cache["access_token"] == "new-token"
    assert mod._oauth_token_cache["refresh_token"] == "refresh-1"
    client.post.assert_called_once()


def test_refresh_oauth_token_without_refresh_token_falls_back_to_get_token():
    """_refresh_oauth_token delegates to _get_oauth_token when no refresh token exists."""
    with patch.object(mod, "_get_oauth_token", return_value="fallback-token") as get_token:
        result = mod._refresh_oauth_token()

    assert result == "fallback-token"
    get_token.assert_called_once()


def test_refresh_oauth_token_uses_refresh_token_and_updates_cache():
    """_refresh_oauth_token posts refresh grant and updates cached tokens."""
    mod._oauth_token_cache["refresh_token"] = "old-refresh"
    response = MagicMock()
    response.json.return_value = {"access_token": "refreshed-token", "refresh_token": "new-refresh"}
    response.raise_for_status.return_value = None
    client = MagicMock()
    client.post.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(mod.httpx, "Client", return_value=client_cm):
        result = mod._refresh_oauth_token()

    assert result == "refreshed-token"
    assert mod._oauth_token_cache["access_token"] == "refreshed-token"
    assert mod._oauth_token_cache["refresh_token"] == "new-refresh"
    _, kwargs = client.post.call_args
    assert kwargs["data"]["grant_type"] == "refresh_token"
    assert kwargs["data"]["refresh_token"] == "old-refresh"


def test_post_cxml_to_sap_erp_posts_with_basic_auth_and_returns_success_result(mock_logger, correlation_properties):
    """post_cxml_to_sap_erp sends XML using basic auth and returns normalized response data."""
    response = MagicMock()
    response.status_code = 201
    response.text = "created"
    response.headers = {"Content-Type": "application/xml"}
    client = MagicMock()
    client.post.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(mod, "get_run_logger", return_value=mock_logger), \
         patch.object(mod, "ERP_AUTH_TYPE", "basic"), \
         patch.object(mod, "ERP_USERNAME", "user"), \
         patch.object(mod, "ERP_PASSWORD", "pass"), \
         patch.object(mod.httpx, "Client", return_value=client_cm):
        result = mod.post_cxml_to_sap_erp.fn("<xml/>", correlation_properties)

    assert result["status_code"] == 201
    assert result["is_success"] is True
    _, kwargs = client.post.call_args
    assert kwargs["headers"]["X-Correlation-Id"] == "corr-123"
    assert isinstance(kwargs["auth"], mod.httpx.BasicAuth)
    assert kwargs["content"] == b"<xml/>"


def test_post_cxml_to_sap_erp_uses_bearer_token_header(mock_logger, correlation_properties):
    """post_cxml_to_sap_erp includes bearer authorization header when configured."""
    response = MagicMock(status_code=200, text="ok", headers={})
    client = MagicMock()
    client.post.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(mod, "get_run_logger", return_value=mock_logger), \
         patch.object(mod, "ERP_AUTH_TYPE", "bearer"), \
         patch.object(mod, "ERP_BEARER_TOKEN", "token-123"), \
         patch.object(mod.httpx, "Client", return_value=client_cm):
        result = mod.post_cxml_to_sap_erp.fn("<xml/>", correlation_properties)

    assert result["is_success"] is True
    _, kwargs = client.post.call_args
    assert kwargs["headers"]["Authorization"] == "Bearer token-123"
    assert kwargs["auth"] is None


def test_post_cxml_to_sap_erp_retries_on_oauth_401_with_refreshed_token(mock_logger, correlation_properties):
    """post_cxml_to_sap_erp refreshes OAuth token and retries after a 401 response."""
    first = MagicMock(status_code=401, text="unauthorized", headers={})
    second = MagicMock(status_code=200, text="ok", headers={"X": "1"})
    client = MagicMock()
    client.post.side_effect = [first, second]
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(mod, "get_run_logger", return_value=mock_logger), \
         patch.object(mod, "ERP_AUTH_TYPE", "oauth"), \
         patch.object(mod, "_get_oauth_token", return_value="expired-token"), \
         patch.object(mod, "_refresh_oauth_token", return_value="fresh-token"), \
         patch.object(mod.httpx, "Client", return_value=client_cm):
        result = mod.post_cxml_to_sap_erp.fn("<xml/>", correlation_properties)

    assert result["status_code"] == 200
    assert result["is_success"] is True
    assert client.post.call_count == 2
    first_call_headers = client.post.call_args_list[0].kwargs["headers"]
    second_call_headers = client.post.call_args_list[1].kwargs["headers"]
    assert first_call_headers["Authorization"] == "Bearer expired-token"
    assert second_call_headers["Authorization"] == "Bearer fresh-token"


def test_post_cxml_to_sap_erp_returns_failure_result_for_non_2xx(mock_logger, correlation_properties):
    """post_cxml_to_sap_erp marks non-2xx responses as unsuccessful."""
    response = MagicMock(status_code=500, text="server error", headers={"A": "B"})
    client = MagicMock()
    client.post.return_value = response
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(mod, "get_run_logger", return_value=mock_logger), patch.object(mod.httpx, "Client", return_value=client_cm):
        result = mod.post_cxml_to_sap_erp.fn("<xml/>", correlation_properties)

    assert result == {
        "status_code": 500,
        "response_text": "server error",
        "response_headers": {"A": "B"},
        "is_success": False,
    }


def test_post_cxml_to_sap_erp_raises_when_http_client_fails(mock_logger, correlation_properties):
    """post_cxml_to_sap_erp re-raises client exceptions from the HTTP layer."""
    client = MagicMock()
    client.post.side_effect = RuntimeError("network down")
    client_cm = MagicMock()
    client_cm.__enter__.return_value = client
    client_cm.__exit__.return_value = None

    with patch.object(mod, "get_run_logger", return_value=mock_logger), patch.object(mod.httpx, "Client", return_value=client_cm):
        with pytest.raises(RuntimeError, match="network down"):
            mod.post_cxml_to_sap_erp.fn("<xml/>", correlation_properties)

    mock_logger.error.assert_called()


def test_notify_success_logs_acceptance(mock_logger):
    """notify_success logs the successful ERP acceptance message."""
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        result = mod.notify_success.fn("corr-123")

    assert result is None
    mock_logger.info.assert_any_call("Order accepted by ERP for correlationId=%s", "corr-123")


def test_notify_failure_sends_email_without_tls_or_login(mock_logger):
    """notify_failure sends an email alert using SMTP without TLS when not configured."""
    smtp = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp
    smtp_cm.__exit__.return_value = None

    with patch.object(mod, "get_run_logger", return_value=mock_logger), \
         patch.object(mod, "SMTP_USE_TLS", False), \
         patch.object(mod, "SMTP_USERNAME", ""), \
         patch.object(mod.smtplib, "SMTP", return_value=smtp_cm):
        result = mod.notify_failure.fn("corr-123", 500, "bad response")

    assert result is None
    smtp.starttls.assert_not_called()
    smtp.login.assert_not_called()
    smtp.send_message.assert_called_once()
    message = smtp.send_message.call_args.args[0]
    assert message["Subject"] == "ERP rejected order corr-123 status=500"
    assert "bad response" in message.get_content()


def test_notify_failure_uses_tls_and_login_when_configured(mock_logger):
    """notify_failure starts TLS and logs in when SMTP credentials are configured."""
    smtp = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp
    smtp_cm.__exit__.return_value = None

    with patch.object(mod, "get_run_logger", return_value=mock_logger), \
         patch.object(mod, "SMTP_USE_TLS", True), \
         patch.object(mod, "SMTP_USERNAME", "mailer"), \
         patch.object(mod, "SMTP_PASSWORD", "secret"), \
         patch.object(mod.smtplib, "SMTP", return_value=smtp_cm):
        mod.notify_failure.fn("corr-123", 400, "rejected")

    smtp.starttls.assert_called_once()
    smtp.login.assert_called_once_with("mailer", "secret")
    smtp.send_message.assert_called_once()


def test_notify_failure_raises_when_smtp_send_fails(mock_logger):
    """notify_failure re-raises SMTP errors encountered during send."""
    smtp = MagicMock()
    smtp.send_message.side_effect = RuntimeError("smtp failed")
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp
    smtp_cm.__exit__.return_value = None

    with patch.object(mod, "get_run_logger", return_value=mock_logger), patch.object(mod.smtplib, "SMTP", return_value=smtp_cm):
        with pytest.raises(RuntimeError, match="smtp failed"):
            mod.notify_failure.fn("corr-123", 500, "bad")

    mock_logger.error.assert_called()


def test_return_ack_to_caller_returns_success_ack(mock_logger):
    """return_ack_to_caller builds an accepted acknowledgement for successful ERP results."""
    erp_result = {"is_success": True, "status_code": 200}
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        ack = mod.return_ack_to_caller.fn("corr-123", erp_result)

    assert ack == {
        "correlationId": "corr-123",
        "status": mod.ACK_STATUS_SUCCESS,
        "erpStatusCode": 200,
        "message": "Order accepted by ERP",
    }


def test_return_ack_to_caller_returns_failure_ack(mock_logger):
    """return_ack_to_caller builds a rejected acknowledgement for failed ERP results."""
    erp_result = {"is_success": False, "status_code": 500}
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        ack = mod.return_ack_to_caller.fn("corr-123", erp_result)

    assert ack == {
        "correlationId": "corr-123",
        "status": mod.ACK_STATUS_FAILURE,
        "erpStatusCode": 500,
        "message": "Order rejected by ERP",
    }


def test_return_ack_to_caller_raises_when_required_keys_missing(mock_logger):
    """return_ack_to_caller raises KeyError when ERP result is missing required fields."""
    with patch.object(mod, "get_run_logger", return_value=mock_logger):
        with pytest.raises(KeyError):
            mod.return_ack_to_caller.fn("corr-123", {})

    mock_logger.error.assert_called()


def test_flow_executes_success_path_and_returns_ack(sample_order):
    """JsonToXml_OrderIntake orchestrates tasks and calls success notification on successful ERP post."""
    inbound = json.dumps(sample_order)
    correlation = {"correlation_id": "corr-123", "raw_payload_length": len(inbound)}
    parsed = sample_order
    cxml = "<cxml/>"
    erp_result = {"is_success": True, "status_code": 200, "response_text": "ok"}
    ack = {"correlationId": "corr-123", "status": "ACCEPTED", "erpStatusCode": 200, "message": "Order accepted by ERP"}

    with patch.object(mod, "set_correlation_properties", return_value=correlation) as set_corr, \
         patch.object(mod, "parse_inbound_json", return_value=parsed) as parse_json, \
         patch.object(mod, "map_json_order_to_cxml", return_value=cxml) as map_cxml, \
         patch.object(mod, "post_cxml_to_sap_erp", return_value=erp_result) as post_erp, \
         patch.object(mod, "notify_success") as notify_success, \
         patch.object(mod, "notify_failure") as notify_failure, \
         patch.object(mod, "return_ack_to_caller", return_value=ack) as return_ack:
        result = mod.JsonToXml_OrderIntake(inbound)

    assert result == ack
    set_corr.assert_called_once_with(inbound)
    parse_json.assert_called_once_with(inbound)
    map_cxml.assert_called_once_with(parsed, correlation)
    post_erp.assert_called_once_with(cxml, correlation)
    notify_success.assert_called_once_with("corr-123")
    notify_failure.assert_not_called()
    return_ack.assert_called_once_with("corr-123", erp_result)


def test_flow_executes_failure_path_and_calls_failure_notification(sample_order):
    """JsonToXml_OrderIntake calls failure notification when ERP rejects the order."""
    inbound = json.dumps(sample_order)
    correlation = {"correlation_id": "corr-123", "raw_payload_length": len(inbound)}
    erp_result = {"is_success": False, "status_code": 500, "response_text": "error"}
    ack = {"correlationId": "corr-123", "status": "REJECTED", "erpStatusCode": 500, "message": "Order rejected by ERP"}

    with patch.object(mod, "set_correlation_properties", return_value=correlation), \
         patch.object(mod, "parse_inbound_json", return_value=sample_order), \
         patch.object(mod, "map_json_order_to_cxml", return_value="<cxml/>"), \
         patch.object(mod, "post_cxml_to_sap_erp", return_value=erp_result), \
         patch.object(mod, "notify_success") as notify_success, \
         patch.object(mod, "notify_failure") as notify_failure, \
         patch.object(mod, "return_ack_to_caller", return_value=ack):
        result = mod.JsonToXml_OrderIntake(inbound)

    assert result == ack
    notify_success.assert_not_called()
    notify_failure.assert_called_once_with("corr-123", 500, "error")


def test_flow_uses_environment_default_input_when_argument_is_none():
    """JsonToXml_OrderIntake reads inbound JSON from environment when no argument is provided."""
    env_payload = '{"orderId":"ENV-1","items":[]}'
    correlation = {"correlation_id": "corr-env", "raw_payload_length": len(env_payload)}
    erp_result = {"is_success": True, "status_code": 200, "response_text": "ok"}
    ack = {"correlationId": "corr-env", "status": "ACCEPTED", "erpStatusCode": 200, "message": "Order accepted by ERP"}

    with patch.object(mod.os, "environ", {"INBOUND_JSON_TEXT": env_payload}), \
         patch.object(mod, "set_correlation_properties", return_value=correlation) as set_corr, \
         patch.object(mod, "parse_inbound_json", return_value={"orderId": "ENV-1", "items": []}), \
         patch.object(mod, "map_json_order_to_cxml", return_value="<cxml/>"), \
         patch.object(mod, "post_cxml_to_sap_erp", return_value=erp_result), \
         patch.object(mod, "notify_success"), \
         patch.object(mod, "return_ack_to_caller", return_value=ack):
        result = mod.JsonToXml_OrderIntake(None)

    assert result == ack
    set_corr.assert_called_once_with(env_payload)
