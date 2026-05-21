"""
Process: JsonToXml_OrderIntake
Source: Boomi
Converts inbound JSON orders to cXML, posts to SAP ERP, and returns an ACK.
Inputs: inbound order JSON, ERP endpoint/auth, SMTP settings
Outputs: ERP POST result, ACK document, operational notifications
"""

import json
import os
import smtplib
import uuid
from email.message import EmailMessage
from typing import Any, Dict, Optional

import httpx
from lxml import etree
from prefect import flow, task
from prefect.logging import get_run_logger

ERP_BASE_URL = os.environ.get("ERP_BASE_URL", "http://localhost:8080")
ERP_ORDER_PATH = os.environ.get("ERP_ORDER_PATH", "/orders/cxml")
ERP_TIMEOUT_SECONDS = float(os.environ.get("ERP_TIMEOUT_SECONDS", "30"))
ERP_AUTH_TYPE = os.environ.get("ERP_AUTH_TYPE", "none")
ERP_USERNAME = os.environ.get("ERP_USERNAME", "")
ERP_PASSWORD = os.environ.get("ERP_PASSWORD", "")
ERP_BEARER_TOKEN = os.environ.get("ERP_BEARER_TOKEN", "")
ERP_OAUTH_TOKEN_URL = os.environ.get("ERP_OAUTH_TOKEN_URL", "")
ERP_OAUTH_CLIENT_ID = os.environ.get("ERP_OAUTH_CLIENT_ID", "")
ERP_OAUTH_CLIENT_SECRET = os.environ.get("ERP_OAUTH_CLIENT_SECRET", "")
ERP_OAUTH_SCOPE = os.environ.get("ERP_OAUTH_SCOPE", "")
ERP_VERIFY_SSL = os.environ.get("ERP_VERIFY_SSL", "true").lower() == "true"

SMTP_HOST = os.environ.get("SMTP_HOST", "localhost")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "25"))
SMTP_USERNAME = os.environ.get("SMTP_USERNAME", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
SMTP_USE_TLS = os.environ.get("SMTP_USE_TLS", "false").lower() == "true"
SMTP_FROM = os.environ.get("SMTP_FROM", "noreply@acmecorp.com")
ALERT_EMAIL_RECIPIENTS = os.environ.get("ALERT_EMAIL_RECIPIENTS", "integration-ops@acmecorp.com")

CXML_FROM_IDENTITY = os.environ.get("CXML_FROM_IDENTITY", "ACME_BUYER")
CXML_TO_IDENTITY = os.environ.get("CXML_TO_IDENTITY", "SAP_ERP")
CXML_SENDER_IDENTITY = os.environ.get("CXML_SENDER_IDENTITY", "ACME_INTEGRATION")
CXML_SENDER_SHARED_SECRET = os.environ.get("CXML_SENDER_SHARED_SECRET", "change-me")
CXML_PAYLOAD_ID_DOMAIN = os.environ.get("CXML_PAYLOAD_ID_DOMAIN", "acmecorp.com")
ACK_STATUS_SUCCESS = os.environ.get("ACK_STATUS_SUCCESS", "ACCEPTED")
ACK_STATUS_FAILURE = os.environ.get("ACK_STATUS_FAILURE", "REJECTED")

_oauth_token_cache: Dict[str, Any] = {}


@task
def set_correlation_properties(inbound_json_text: str) -> Dict[str, Any]:
    logger = get_run_logger()
    logger.info("Starting task: set_correlation_properties")
    try:
        correlation_id = str(uuid.uuid4())
        properties = {
            "correlation_id": correlation_id,
            "raw_payload_length": len(inbound_json_text or ""),
        }
        logger.info("Completed task: set_correlation_properties")
        return properties
    except Exception as exc:
        logger.error("Error in task set_correlation_properties: %s", exc)
        raise


@task
def parse_inbound_json(inbound_json_text: str) -> Dict[str, Any]:
    logger = get_run_logger()
    logger.info("Starting task: parse_inbound_json")
    try:
        parsed = json.loads(inbound_json_text)
        logger.info("Completed task: parse_inbound_json")
        return parsed
    except Exception as exc:
        logger.error("Error in task parse_inbound_json: %s", exc)
        raise


def _safe_text(value: Any, default: str = "") -> str:
    if value is None:
        return default
    return str(value)


@task
def map_json_order_to_cxml(order_data: Dict[str, Any], correlation_properties: Dict[str, Any]) -> str:
    logger = get_run_logger()
    logger.info("Starting task: map_json_order_to_cxml")
    try:
        correlation_id = correlation_properties["correlation_id"]
        order_id = _safe_text(order_data.get("orderId") or order_data.get("id"), correlation_id)
        currency = _safe_text(order_data.get("currency"), "USD")
        customer = order_data.get("customer", {}) or {}
        shipping = order_data.get("shippingAddress", {}) or {}
        billing = order_data.get("billingAddress", {}) or {}
        items = order_data.get("items", []) or []

        root = etree.Element(
            "cXML",
            payloadID=f"{correlation_id}@{CXML_PAYLOAD_ID_DOMAIN}",
            timestamp=etree.CDATA(""),
        )
        root.attrib["timestamp"] = __import__("datetime").datetime.utcnow().replace(microsecond=0).isoformat() + "Z"

        header = etree.SubElement(root, "Header")

        frm = etree.SubElement(header, "From")
        frm_cred = etree.SubElement(frm, "Credential", domain="NetworkID")
        etree.SubElement(frm_cred, "Identity").text = CXML_FROM_IDENTITY

        to = etree.SubElement(header, "To")
        to_cred = etree.SubElement(to, "Credential", domain="NetworkID")
        etree.SubElement(to_cred, "Identity").text = CXML_TO_IDENTITY

        sender = etree.SubElement(header, "Sender")
        sender_cred = etree.SubElement(sender, "Credential", domain="NetworkID")
        etree.SubElement(sender_cred, "Identity").text = CXML_SENDER_IDENTITY
        etree.SubElement(sender_cred, "SharedSecret").text = CXML_SENDER_SHARED_SECRET
        etree.SubElement(sender, "UserAgent").text = "Prefect JsonToXml_OrderIntake"

        request = etree.SubElement(root, "Request")
        order_request = etree.SubElement(request, "OrderRequest")

        order_request_header = etree.SubElement(
            order_request,
            "OrderRequestHeader",
            orderID=order_id,
            orderDate=_safe_text(order_data.get("orderDate"), root.attrib["timestamp"]),
            type="new",
        )

        total_amount = 0.0
        for item in items:
            quantity = float(item.get("quantity", 0) or 0)
            unit_price = float(item.get("unitPrice", 0) or 0)
            total_amount += quantity * unit_price

        total = etree.SubElement(order_request_header, "Total")
        money = etree.SubElement(total, "Money", currency=currency)
        money.text = f"{total_amount:.2f}"

        # Map customer identity from JSON into cXML BillTo/ShipTo contact structures.
        if customer:
            bill_to = etree.SubElement(order_request_header, "BillTo")
            bill_contact = etree.SubElement(bill_to, "Address", addressID=_safe_text(customer.get("customerId"), "UNKNOWN"))
            etree.SubElement(bill_contact, "Name").text = _safe_text(customer.get("name"), "Unknown Customer")

        if shipping:
            ship_to = etree.SubElement(order_request_header, "ShipTo")
            ship_address = etree.SubElement(ship_to, "Address", addressID=_safe_text(shipping.get("addressId"), "SHIP"))
            etree.SubElement(ship_address, "Name").text = _safe_text(shipping.get("name") or customer.get("name"), "Ship To")
            postal_address = etree.SubElement(ship_address, "PostalAddress")
            etree.SubElement(postal_address, "Street").text = _safe_text(shipping.get("street"))
            etree.SubElement(postal_address, "City").text = _safe_text(shipping.get("city"))
            etree.SubElement(postal_address, "State").text = _safe_text(shipping.get("state"))
            etree.SubElement(postal_address, "PostalCode").text = _safe_text(shipping.get("postalCode"))
            etree.SubElement(postal_address, "Country").text = _safe_text(shipping.get("country"), "US")

        if billing:
            bill_to = etree.SubElement(order_request_header, "BillTo")
            bill_address = etree.SubElement(bill_to, "Address", addressID=_safe_text(billing.get("addressId"), "BILL"))
            etree.SubElement(bill_address, "Name").text = _safe_text(billing.get("name") or customer.get("name"), "Bill To")
            postal_address = etree.SubElement(bill_address, "PostalAddress")
            etree.SubElement(postal_address, "Street").text = _safe_text(billing.get("street"))
            etree.SubElement(postal_address, "City").text = _safe_text(billing.get("city"))
            etree.SubElement(postal_address, "State").text = _safe_text(billing.get("state"))
            etree.SubElement(postal_address, "PostalCode").text = _safe_text(billing.get("postalCode"))
            etree.SubElement(postal_address, "Country").text = _safe_text(billing.get("country"), "US")

        for index, item in enumerate(items, start=1):
            quantity = _safe_text(item.get("quantity"), "0")
            line_number = _safe_text(item.get("lineNumber"), str(index))
            item_out = etree.SubElement(order_request, "ItemOut", quantity=quantity, lineNumber=line_number)

            item_id = etree.SubElement(item_out, "ItemID")
            etree.SubElement(item_id, "SupplierPartID").text = _safe_text(item.get("sku") or item.get("supplierPartId"), "UNKNOWN")

            item_detail = etree.SubElement(item_out, "ItemDetail")
            etree.SubElement(item_detail, "UnitPrice")
            unit_price_money = etree.SubElement(item_detail.find("UnitPrice"), "Money", currency=currency)
            unit_price_money.text = f"{float(item.get('unitPrice', 0) or 0):.2f}"
            etree.SubElement(item_detail, "Description").text = _safe_text(item.get("description"), "No Description")
            etree.SubElement(item_detail, "UnitOfMeasure").text = _safe_text(item.get("uom"), "EA")
            etree.SubElement(item_detail, "Classification", domain="UNSPSC").text = _safe_text(item.get("classification"), "")

        cxml_text = etree.tostring(root, pretty_print=True, xml_declaration=True, encoding="UTF-8").decode("utf-8")
        logger.info("Completed task: map_json_order_to_cxml")
        return cxml_text
    except Exception as exc:
        logger.error("Error in task map_json_order_to_cxml: %s", exc)
        raise


def _get_oauth_token() -> str:
    if _oauth_token_cache.get("access_token"):
        return _oauth_token_cache["access_token"]

    data = {
        "grant_type": "client_credentials",
        "client_id": ERP_OAUTH_CLIENT_ID,
        "client_secret": ERP_OAUTH_CLIENT_SECRET,
    }
    if ERP_OAUTH_SCOPE:
        data["scope"] = ERP_OAUTH_SCOPE

    with httpx.Client(timeout=ERP_TIMEOUT_SECONDS, verify=ERP_VERIFY_SSL) as client:
        response = client.post(ERP_OAUTH_TOKEN_URL, data=data)
        response.raise_for_status()
        token_payload = response.json()
        _oauth_token_cache["access_token"] = token_payload["access_token"]
        _oauth_token_cache["refresh_token"] = token_payload.get("refresh_token")
        return _oauth_token_cache["access_token"]


def _refresh_oauth_token() -> str:
    refresh_token = _oauth_token_cache.get("refresh_token")
    if not refresh_token:
        return _get_oauth_token()

    data = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "client_id": ERP_OAUTH_CLIENT_ID,
        "client_secret": ERP_OAUTH_CLIENT_SECRET,
    }
    with httpx.Client(timeout=ERP_TIMEOUT_SECONDS, verify=ERP_VERIFY_SSL) as client:
        response = client.post(ERP_OAUTH_TOKEN_URL, data=data)
        response.raise_for_status()
        token_payload = response.json()
        _oauth_token_cache["access_token"] = token_payload["access_token"]
        _oauth_token_cache["refresh_token"] = token_payload.get("refresh_token", refresh_token)
        return _oauth_token_cache["access_token"]


@task
def post_cxml_to_sap_erp(cxml_payload: str, correlation_properties: Dict[str, Any]) -> Dict[str, Any]:
    logger = get_run_logger()
    logger.info("Starting task: post_cxml_to_sap_erp")
    try:
        url = f"{ERP_BASE_URL.rstrip('/')}/{ERP_ORDER_PATH.lstrip('/')}"
        headers = {
            "Content-Type": "application/xml",
            "Accept": "application/xml, application/json, text/plain",
            "X-Correlation-Id": correlation_properties["correlation_id"],
        }

        if ERP_AUTH_TYPE.lower() == "basic":
            auth: Optional[httpx.BasicAuth] = httpx.BasicAuth(ERP_USERNAME, ERP_PASSWORD)
        else:
            auth = None

        if ERP_AUTH_TYPE.lower() == "bearer" and ERP_BEARER_TOKEN:
            headers["Authorization"] = f"Bearer {ERP_BEARER_TOKEN}"
        elif ERP_AUTH_TYPE.lower() == "oauth":
            headers["Authorization"] = f"Bearer {_get_oauth_token()}"

        with httpx.Client(timeout=ERP_TIMEOUT_SECONDS, verify=ERP_VERIFY_SSL) as client:
            response = client.post(url, content=cxml_payload.encode("utf-8"), headers=headers, auth=auth)

            if response.status_code == 401 and ERP_AUTH_TYPE.lower() == "oauth":
                headers["Authorization"] = f"Bearer {_refresh_oauth_token()}"
                response = client.post(url, content=cxml_payload.encode("utf-8"), headers=headers, auth=auth)

        result = {
            "status_code": response.status_code,
            "response_text": response.text,
            "response_headers": dict(response.headers),
            "is_success": str(response.status_code).startswith("2"),
        }
        logger.info("Completed task: post_cxml_to_sap_erp")
        return result
    except Exception as exc:
        logger.error("Error in task post_cxml_to_sap_erp: %s", exc)
        raise


@task
def notify_success(correlation_id: str) -> None:
    logger = get_run_logger()
    logger.info("Starting task: notify_success")
    try:
        logger.info("Order accepted by ERP for correlationId=%s", correlation_id)
        logger.info("Completed task: notify_success")
    except Exception as exc:
        logger.error("Error in task notify_success: %s", exc)
        raise


@task
def notify_failure(correlation_id: str, status_code: int, response_text: str) -> None:
    logger = get_run_logger()
    logger.info("Starting task: notify_failure")
    try:
        logger.error("ERP rejected order %s status=%s", correlation_id, status_code)

        message = EmailMessage()
        message["From"] = SMTP_FROM
        message["To"] = ALERT_EMAIL_RECIPIENTS
        message["Subject"] = f"ERP rejected order {correlation_id} status={status_code}"
        message.set_content(
            f"ERP rejected order.\n\nCorrelation ID: {correlation_id}\nStatus Code: {status_code}\nResponse:\n{response_text}"
        )

        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30) as smtp:
            if SMTP_USE_TLS:
                smtp.starttls()
            if SMTP_USERNAME:
                smtp.login(SMTP_USERNAME, SMTP_PASSWORD)
            smtp.send_message(message)

        logger.info("Completed task: notify_failure")
    except Exception as exc:
        logger.error("Error in task notify_failure: %s", exc)
        raise


@task
def return_ack_to_caller(correlation_id: str, erp_result: Dict[str, Any]) -> Dict[str, Any]:
    logger = get_run_logger()
    logger.info("Starting task: return_ack_to_caller")
    try:
        ack = {
            "correlationId": correlation_id,
            "status": ACK_STATUS_SUCCESS if erp_result["is_success"] else ACK_STATUS_FAILURE,
            "erpStatusCode": erp_result["status_code"],
            "message": "Order accepted by ERP" if erp_result["is_success"] else "Order rejected by ERP",
        }
        logger.info("Completed task: return_ack_to_caller")
        return ack
    except Exception as exc:
        logger.error("Error in task return_ack_to_caller: %s", exc)
        raise


@flow(name="JsonToXml_OrderIntake")
def JsonToXml_OrderIntake(inbound_json_text: Optional[str] = None) -> Dict[str, Any]:
    if inbound_json_text is None:
        inbound_json_text = os.environ.get(
            "INBOUND_JSON_TEXT",
            '{"orderId":"TEST-1001","orderDate":"2025-01-01T00:00:00Z","currency":"USD","customer":{"customerId":"CUST-1","name":"Acme Corp"},"shippingAddress":{"street":"1 Main St","city":"Metropolis","state":"NY","postalCode":"10001","country":"US"},"billingAddress":{"street":"1 Main St","city":"Metropolis","state":"NY","postalCode":"10001","country":"US"},"items":[{"lineNumber":"1","sku":"ABC123","description":"Widget","quantity":2,"unitPrice":10.5,"uom":"EA"}]}',
        )

    correlation_properties = set_correlation_properties(inbound_json_text)
    order_data = parse_inbound_json(inbound_json_text)
    cxml_payload = map_json_order_to_cxml(order_data, correlation_properties)
    erp_result = post_cxml_to_sap_erp(cxml_payload, correlation_properties)

    if erp_result["is_success"]:
        notify_success(correlation_properties["correlation_id"])
    else:
        notify_failure(correlation_properties["correlation_id"], erp_result["status_code"], erp_result["response_text"])

    return return_ack_to_caller(correlation_properties["correlation_id"], erp_result)


if __name__ == "__main__":
    JsonToXml_OrderIntake()