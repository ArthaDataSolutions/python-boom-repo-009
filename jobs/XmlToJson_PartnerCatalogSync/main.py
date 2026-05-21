"""
Process: XmlToJson_PartnerCatalogSync
Source: Boomi
Syncs supplier catalog XML from SFTP, maps products to JSON, routes by stock, posts to APIs, and emails a summary.
Inputs: SFTP XML catalog, API credentials/config, SMTP config
Outputs: Storefront/archive API posts, summary email
"""

import json
import os
import smtplib
from email.mime.text import MIMEText
from typing import Any, Dict, List

import httpx
from lxml import etree
from prefect import flow, task, get_run_logger

try:
    import paramiko
except ImportError:
    paramiko = None


SFTP_HOST = os.environ.get("SFTP_HOST", "localhost")
SFTP_PORT = int(os.environ.get("SFTP_PORT", "22"))
SFTP_USERNAME = os.environ.get("SFTP_USERNAME", "supplier_user")
SFTP_PASSWORD = os.environ.get("SFTP_PASSWORD", "")
SFTP_PRIVATE_KEY_PATH = os.environ.get("SFTP_PRIVATE_KEY_PATH", "")
SFTP_PRIVATE_KEY_PASSPHRASE = os.environ.get("SFTP_PRIVATE_KEY_PASSPHRASE", "")
SFTP_REMOTE_PATH = os.environ.get("SFTP_REMOTE_PATH", "/outbound/catalog.xml")

ECOM_API_BASE_URL = os.environ.get("ECOM_API_BASE_URL", "https://api.example.com")
ECOM_OAUTH_TOKEN_URL = os.environ.get("ECOM_OAUTH_TOKEN_URL", "https://api.example.com/oauth/token")
ECOM_CLIENT_ID = os.environ.get("ECOM_CLIENT_ID", "")
ECOM_CLIENT_SECRET = os.environ.get("ECOM_CLIENT_SECRET", "")
ECOM_OAUTH_SCOPE = os.environ.get("ECOM_OAUTH_SCOPE", "")
ECOM_POST_CATALOG_PATH = os.environ.get("ECOM_POST_CATALOG_PATH", "/storefront/catalog/items")
ECOM_POST_ARCHIVE_PATH = os.environ.get("ECOM_POST_ARCHIVE_PATH", "/archive/catalog/items")
ECOM_TIMEOUT_SECONDS = float(os.environ.get("ECOM_TIMEOUT_SECONDS", "30"))

SMTP_HOST = os.environ.get("SMTP_HOST", "localhost")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "25"))
SMTP_USERNAME = os.environ.get("SMTP_USERNAME", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
SMTP_USE_TLS = os.environ.get("SMTP_USE_TLS", "false").lower() == "true"
SMTP_FROM = os.environ.get("SMTP_FROM", "noreply@acmecorp.com")
SMTP_TO = os.environ.get("SMTP_TO", "merchandising-ops@acmecorp.com")
SMTP_SUBJECT = os.environ.get("SMTP_SUBJECT", "Partner Catalog Sync Summary")

_oauth_token_cache: Dict[str, Any] = {}


def _get_text(element: etree._Element, xpath: str, default: str = "") -> str:
    result = element.xpath(xpath)
    if not result:
        return default
    value = result[0]
    if isinstance(value, etree._Element):
        return (value.text or default).strip()
    return str(value).strip()


def _to_int(value: Any, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(float(str(value).strip()))
    except Exception:
        return default


def _to_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(str(value).strip())
    except Exception:
        return default


def _load_private_key():
    if paramiko is None:
        raise ImportError("paramiko is required for the Boomi SFTP connector flow. Install paramiko>=3.4.0")
    if not SFTP_PRIVATE_KEY_PATH:
        raise ValueError("SFTP_PRIVATE_KEY_PATH is required when password authentication is not used.")
    key_exceptions = []
    for key_cls in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey, paramiko.DSSKey):
        try:
            return key_cls.from_private_key_file(
                SFTP_PRIVATE_KEY_PATH,
                password=SFTP_PRIVATE_KEY_PASSPHRASE or None,
            )
        except Exception as exc:
            key_exceptions.append(exc)
    raise ValueError(f"Unable to load private key from {SFTP_PRIVATE_KEY_PATH}: {key_exceptions[-1]}")


def _get_oauth_token() -> str:
    if _oauth_token_cache.get("access_token"):
        return _oauth_token_cache["access_token"]

    data = {
        "grant_type": "client_credentials",
        "client_id": ECOM_CLIENT_ID,
        "client_secret": ECOM_CLIENT_SECRET,
    }
    if ECOM_OAUTH_SCOPE:
        data["scope"] = ECOM_OAUTH_SCOPE

    with httpx.Client(timeout=ECOM_TIMEOUT_SECONDS) as client:
        response = client.post(
            ECOM_OAUTH_TOKEN_URL,
            data=data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        response.raise_for_status()
        token_payload = response.json()
        _oauth_token_cache["access_token"] = token_payload["access_token"]
        _oauth_token_cache["refresh_token"] = token_payload.get("refresh_token")
        return _oauth_token_cache["access_token"]


def _refresh_oauth_token() -> str:
    refresh_token = _oauth_token_cache.get("refresh_token")
    if not refresh_token:
        _oauth_token_cache.clear()
        return _get_oauth_token()

    data = {
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "client_id": ECOM_CLIENT_ID,
        "client_secret": ECOM_CLIENT_SECRET,
    }
    if ECOM_OAUTH_SCOPE:
        data["scope"] = ECOM_OAUTH_SCOPE

    with httpx.Client(timeout=ECOM_TIMEOUT_SECONDS) as client:
        response = client.post(
            ECOM_OAUTH_TOKEN_URL,
            data=data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        response.raise_for_status()
        token_payload = response.json()
        _oauth_token_cache["access_token"] = token_payload["access_token"]
        _oauth_token_cache["refresh_token"] = token_payload.get("refresh_token", refresh_token)
        return _oauth_token_cache["access_token"]


@task
def get_catalog_xml_from_supplier_sftp() -> str:
    logger = get_run_logger()
    logger.info("Starting task: Get Catalog XML from Supplier SFTP")
    if paramiko is None:
        raise ImportError("paramiko is required for the Boomi SFTP connector flow. Install paramiko>=3.4.0")
    transport = None
    sftp = None
    try:
        transport = paramiko.Transport((SFTP_HOST, SFTP_PORT))
        if SFTP_PASSWORD:
            transport.connect(username=SFTP_USERNAME, password=SFTP_PASSWORD)
        else:
            private_key = _load_private_key()
            transport.connect(username=SFTP_USERNAME, pkey=private_key)

        sftp = paramiko.SFTPClient.from_transport(transport)
        with sftp.open(SFTP_REMOTE_PATH, "r") as remote_file:
            xml_content = remote_file.read()
            if isinstance(xml_content, bytes):
                xml_content = xml_content.decode("utf-8")
        logger.info("Completed task: Get Catalog XML from Supplier SFTP")
        return xml_content
    except Exception as exc:
        logger.error("Error in task Get Catalog XML from Supplier SFTP: %s", exc)
        raise
    finally:
        if sftp is not None:
            sftp.close()
        if transport is not None:
            transport.close()


@task
def split_per_product_element(xml_content: str) -> List[str]:
    logger = get_run_logger()
    logger.info("Starting task: Split per <Product> Element")
    try:
        root = etree.fromstring(xml_content.encode("utf-8"))
        product_elements = root.xpath("/Catalog/Product")
        product_xml_documents = [
            etree.tostring(product_element, encoding="unicode")
            for product_element in product_elements
        ]
        logger.info("Completed task: Split per <Product> Element")
        return product_xml_documents
    except Exception as exc:
        logger.error("Error in task Split per <Product> Element: %s", exc)
        raise


@task
def parse_xml_to_profile(product_xml: str) -> Dict[str, Any]:
    logger = get_run_logger()
    logger.info("Starting task: Parse XML to Profile")
    try:
        product_element = etree.fromstring(product_xml.encode("utf-8"))
        profile = {
            "supplier_product_id": _get_text(product_element, "./ProductID | ./Id | ./SKU"),
            "sku": _get_text(product_element, "./SKU | ./Sku | ./ProductCode"),
            "name": _get_text(product_element, "./Name | ./Title"),
            "description": _get_text(product_element, "./Description | ./LongDescription"),
            "category": _get_text(product_element, "./Category | ./CategoryName"),
            "brand": _get_text(product_element, "./Brand | ./Manufacturer"),
            "price": _to_float(_get_text(product_element, "./Price | ./UnitPrice"), 0.0),
            "currency": _get_text(product_element, "./Currency", "USD"),
            "on_hand": _to_int(_get_text(product_element, "./OnHand | ./Inventory/OnHand | ./QuantityAvailable"), 0),
            "upc": _get_text(product_element, "./UPC | ./Barcode"),
            "image_url": _get_text(product_element, "./ImageURL | ./ImageUrl | ./PrimaryImage"),
        }
        logger.info("Completed task: Parse XML to Profile")
        return profile
    except Exception as exc:
        logger.error("Error in task Parse XML to Profile: %s", exc)
        raise


@task
def map_xml_product_to_json_catalog_item(product_profile: Dict[str, Any]) -> Dict[str, Any]:
    logger = get_run_logger()
    logger.info("Starting task: Map XML Product -> JSON CatalogItem")
    try:
        catalog_item = {
            "externalId": product_profile.get("supplier_product_id") or product_profile.get("sku"),
            "sku": product_profile.get("sku") or product_profile.get("supplier_product_id"),
            "title": product_profile.get("name"),
            "description": product_profile.get("description"),
            "category": product_profile.get("category"),
            "brand": product_profile.get("brand"),
            "price": {
                "amount": product_profile.get("price", 0.0),
                "currency": product_profile.get("currency", "USD"),
            },
            "inventory": {
                "onHand": product_profile.get("on_hand", 0),
                "inStock": product_profile.get("on_hand", 0) > 0,
            },
            "identifiers": {
                "upc": product_profile.get("upc"),
            },
            "media": {
                "primaryImageUrl": product_profile.get("image_url"),
            },
        }
        logger.info("Completed task: Map XML Product -> JSON CatalogItem")
        return catalog_item
    except Exception as exc:
        logger.error("Error in task Map XML Product -> JSON CatalogItem: %s", exc)
        raise


@task
def in_stock(catalog_item: Dict[str, Any]) -> bool:
    logger = get_run_logger()
    logger.info("Starting task: In Stock?")
    try:
        result = _to_int(catalog_item.get("inventory", {}).get("onHand", 0), 0) > 0
        logger.info("Completed task: In Stock?")
        return result
    except Exception as exc:
        logger.error("Error in task In Stock?: %s", exc)
        raise


@task
def post_catalog_item_to_storefront_api(catalog_item: Dict[str, Any]) -> Dict[str, Any]:
    logger = get_run_logger()
    logger.info("Starting task: POST CatalogItem to Storefront API")
    try:
        token = _get_oauth_token()
        url = f"{ECOM_API_BASE_URL.rstrip('/')}{ECOM_POST_CATALOG_PATH}"
        payload = json.dumps(catalog_item)

        with httpx.Client(timeout=ECOM_TIMEOUT_SECONDS) as client:
            response = client.post(
                url,
                content=payload,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/json",
                },
            )
            if response.status_code == 401:
                token = _refresh_oauth_token()
                response = client.post(
                    url,
                    content=payload,
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                )
            response.raise_for_status()
            result = response.json() if response.content else {"status_code": response.status_code}
        logger.info("Completed task: POST CatalogItem to Storefront API")
        return result
    except Exception as exc:
        logger.error("Error in task POST CatalogItem to Storefront API: %s", exc)
        raise


@task
def post_out_of_stock_to_archive_index(catalog_item: Dict[str, Any]) -> Dict[str, Any]:
    logger = get_run_logger()
    logger.info("Starting task: POST Out-of-Stock to Archive Index")
    try:
        token = _get_oauth_token()
        url = f"{ECOM_API_BASE_URL.rstrip('/')}{ECOM_POST_ARCHIVE_PATH}"
        payload = json.dumps(catalog_item)

        with httpx.Client(timeout=ECOM_TIMEOUT_SECONDS) as client:
            response = client.post(
                url,
                content=payload,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/json",
                },
            )
            if response.status_code == 401:
                token = _refresh_oauth_token()
                response = client.post(
                    url,
                    content=payload,
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    },
                )
            response.raise_for_status()
            result = response.json() if response.content else {"status_code": response.status_code}
        logger.info("Completed task: POST Out-of-Stock to Archive Index")
        return result
    except Exception as exc:
        logger.error("Error in task POST Out-of-Stock to Archive Index: %s", exc)
        raise


@task
def email_run_summary(items_processed: int, posted_count: int, archived_count: int) -> None:
    logger = get_run_logger()
    logger.info("Starting task: Email Run Summary")
    try:
        body = (
            f"Partner catalog sync complete. Items processed: {items_processed}\n"
            f"Posted to storefront: {posted_count}\n"
            f"Archived as out-of-stock: {archived_count}"
        )
        message = MIMEText(body)
        message["Subject"] = SMTP_SUBJECT
        message["From"] = SMTP_FROM
        message["To"] = SMTP_TO

        with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as smtp:
            if SMTP_USE_TLS:
                smtp.starttls()
            if SMTP_USERNAME:
                smtp.login(SMTP_USERNAME, SMTP_PASSWORD)
            smtp.sendmail(SMTP_FROM, [addr.strip() for addr in SMTP_TO.split(",") if addr.strip()], message.as_string())
        logger.info("Completed task: Email Run Summary")
    except Exception as exc:
        logger.error("Error in task Email Run Summary: %s", exc)
        raise


@flow(name="XmlToJson_PartnerCatalogSync")
def XmlToJson_PartnerCatalogSync() -> None:
    xml_content = get_catalog_xml_from_supplier_sftp()
    product_xml_documents = split_per_product_element(xml_content)

    items_processed = 0
    posted_count = 0
    archived_count = 0

    for product_xml in product_xml_documents:
        product_profile = parse_xml_to_profile(product_xml)
        catalog_item = map_xml_product_to_json_catalog_item(product_profile)
        is_in_stock = in_stock(catalog_item)

        if is_in_stock:
            post_catalog_item_to_storefront_api(catalog_item)
            posted_count += 1
        else:
            post_out_of_stock_to_archive_index(catalog_item)
            archived_count += 1

        items_processed += 1

    email_run_summary(items_processed, posted_count, archived_count)


if __name__ == "__main__":
    XmlToJson_PartnerCatalogSync()