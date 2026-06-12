#!/usr/bin/env python3
"""
semi_structured_etl.py

Python-based ingestion and transformation pipeline for semi-structured JSON data.

Public source:
    DummyJSON Products API
    https://dummyjson.com/products?limit=30

Why this source:
    The API returns nested JSON with:
        - root-level array: products
        - nested objects: dimensions, meta
        - arrays: tags, images, reviews

Outputs:
    output/products.csv
    output/product_reviews.csv
    output/product_tags.csv
    output/product_images.csv

Usage:
    python semi_structured_etl.py
    python semi_structured_etl.py --limit 10 --output-dir output
    python semi_structured_etl.py --use-sample --output-dir output

The --use-sample option is useful for offline local verification. The default behavior
ingests from the public API endpoint.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import sys
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path
from typing import Any


DEFAULT_SOURCE_URL = "https://dummyjson.com/products?limit={limit}"


SAMPLE_DATA: dict[str, Any] = {
    "products": [
        {
            "id": 1,
            "title": "Essence Mascara Lash Princess",
            "description": "A popular mascara known for volumizing and lengthening effects.",
            "category": "beauty",
            "price": 9.99,
            "discountPercentage": 7.17,
            "rating": 4.94,
            "stock": 5,
            "tags": ["beauty", "mascara"],
            "brand": "Essence",
            "sku": "RCH45Q1A",
            "weight": 2,
            "dimensions": {"width": 23.17, "height": 14.43, "depth": 28.01},
            "warrantyInformation": "1 month warranty",
            "shippingInformation": "Ships in 1 month",
            "availabilityStatus": "Low Stock",
            "reviews": [
                {
                    "rating": 2,
                    "comment": "Very unhappy with my purchase!",
                    "date": "2024-05-23T08:56:21.618Z",
                    "reviewerName": "John Doe",
                    "reviewerEmail": "john.doe@example.com",
                },
                {
                    "rating": 5,
                    "comment": "Very satisfied!",
                    "date": "2024-05-23T08:56:21.618Z",
                    "reviewerName": "Jane Smith",
                    "reviewerEmail": "jane.smith@example.com",
                },
            ],
            "returnPolicy": "30 days return policy",
            "minimumOrderQuantity": 24,
            "meta": {
                "createdAt": "2024-05-23T08:56:21.618Z",
                "updatedAt": "2024-05-23T08:56:21.618Z",
                "barcode": "9164035109868",
                "qrCode": "https://assets.dummyjson.com/public/qr-code.png",
            },
            "images": [
                "https://cdn.dummyjson.com/product-images/beauty/essence-mascara-lash-princess/1.webp"
            ],
            "thumbnail": "https://cdn.dummyjson.com/product-images/beauty/essence-mascara-lash-princess/thumbnail.webp",
        },
        {
            "id": 2,
            "title": "Eyeshadow Palette with Mirror",
            "description": "A versatile eyeshadow palette with a built-in mirror.",
            "category": "beauty",
            "price": 19.99,
            "discountPercentage": 5.5,
            "rating": 3.28,
            "stock": 44,
            "tags": ["beauty", "eyeshadow"],
            "brand": "Glamour Beauty",
            "sku": "MVCFH27F",
            "weight": 3,
            "dimensions": {"width": 12.42, "height": 8.63, "depth": 29.13},
            "warrantyInformation": "1 year warranty",
            "shippingInformation": "Ships in 2 weeks",
            "availabilityStatus": "In Stock",
            "reviews": [
                {
                    "rating": 4,
                    "comment": "Very satisfied!",
                    "date": "2024-05-23T08:56:21.618Z",
                    "reviewerName": "Alice Johnson",
                    "reviewerEmail": "alice.johnson@example.com",
                }
            ],
            "returnPolicy": "30 days return policy",
            "minimumOrderQuantity": 32,
            "meta": {
                "createdAt": "2024-05-23T08:56:21.618Z",
                "updatedAt": "2024-05-23T08:56:21.618Z",
                "barcode": "2817839095220",
                "qrCode": "https://assets.dummyjson.com/public/qr-code.png",
            },
            "images": [
                "https://cdn.dummyjson.com/product-images/beauty/eyeshadow-palette-with-mirror/1.webp"
            ],
            "thumbnail": "https://cdn.dummyjson.com/product-images/beauty/eyeshadow-palette-with-mirror/thumbnail.webp",
        },
        {
            "id": 3,
            "title": "Powder Canister",
            "description": "A finely milled setting powder for a matte finish.",
            "category": "beauty",
            "price": 14.99,
            "discountPercentage": 18.14,
            "rating": 3.82,
            "stock": 59,
            "tags": ["beauty", "face powder"],
            "brand": "Velvet Touch",
            "sku": "9EN8WLT2",
            "weight": 8,
            "dimensions": {"width": 24.16, "height": 10.7, "depth": 11.07},
            "warrantyInformation": "2 year warranty",
            "shippingInformation": "Ships in 1-2 business days",
            "availabilityStatus": "In Stock",
            "reviews": [],
            "returnPolicy": "60 days return policy",
            "minimumOrderQuantity": 25,
            "meta": {
                "createdAt": "2024-05-23T08:56:21.618Z",
                "updatedAt": "2024-05-23T08:56:21.618Z",
                "barcode": "0516267971277",
                "qrCode": "https://assets.dummyjson.com/public/qr-code.png",
            },
            "images": [
                "https://cdn.dummyjson.com/product-images/beauty/powder-canister/1.webp",
                "https://cdn.dummyjson.com/product-images/beauty/powder-canister/2.webp",
            ],
            "thumbnail": "https://cdn.dummyjson.com/product-images/beauty/powder-canister/thumbnail.webp",
        },
    ],
    "total": 3,
    "skip": 0,
    "limit": 3,
}


PRODUCT_COLUMNS = [
    "product_id",
    "title",
    "description",
    "category",
    "brand",
    "sku",
    "price",
    "discount_percentage",
    "rating",
    "stock",
    "weight",
    "dimension_width",
    "dimension_height",
    "dimension_depth",
    "warranty_information",
    "shipping_information",
    "availability_status",
    "return_policy",
    "minimum_order_quantity",
    "created_at",
    "updated_at",
    "barcode",
    "qr_code",
    "thumbnail",
]

REVIEW_COLUMNS = [
    "review_id",
    "product_id",
    "review_rating",
    "review_comment",
    "review_date",
    "reviewer_name",
    "reviewer_email",
]

TAG_COLUMNS = ["product_id", "tag_sequence", "tag"]
IMAGE_COLUMNS = ["product_id", "image_sequence", "image_url"]


def configure_logging() -> None:
    """Configure basic console logging."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )


def fetch_json(source_url: str, timeout_seconds: int = 20) -> dict[str, Any]:
    """
    Fetch JSON from an HTTP endpoint with network and malformed JSON handling.

    Args:
        source_url: Public API endpoint.
        timeout_seconds: HTTP timeout.

    Returns:
        Parsed JSON dictionary.

    Raises:
        RuntimeError: If the request fails or the response is malformed.
    """
    logging.info("Ingesting semi-structured JSON from %s", source_url)

    try:
        request = urllib.request.Request(
            source_url,
            headers={"User-Agent": "semi-structured-etl/1.0"},
        )
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            status_code = getattr(response, "status", None)
            if status_code and status_code >= 400:
                raise RuntimeError(f"HTTP request failed with status code {status_code}")

            raw_payload = response.read().decode("utf-8")

    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"HTTP error while fetching data: {exc.code} {exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Network error while fetching data: {exc.reason}") from exc
    except TimeoutError as exc:
        raise RuntimeError("Network timeout while fetching data") from exc

    try:
        parsed = json.loads(raw_payload)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Malformed JSON response: {exc}") from exc

    if not isinstance(parsed, dict):
        raise RuntimeError("Expected top-level JSON object but received another type.")

    return parsed


def safe_float(value: Any, default: float | None = None) -> float | None:
    """Convert a value to float while handling blanks and invalid values."""
    if value in (None, ""):
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        logging.warning("Could not convert value to float: %r", value)
        return default


def safe_int(value: Any, default: int | None = None) -> int | None:
    """Convert a value to int while handling blanks and invalid values."""
    if value in (None, ""):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        logging.warning("Could not convert value to int: %r", value)
        return default


def normalize_iso_datetime(value: Any) -> str | None:
    """
    Normalize ISO-like timestamps to a consistent string format.

    Returns None for missing or malformed timestamps.
    """
    if not value:
        return None

    if not isinstance(value, str):
        logging.warning("Expected timestamp string but received: %r", value)
        return None

    try:
        # Handles timestamps ending in Z by converting them to UTC offset.
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.isoformat()
    except ValueError:
        logging.warning("Malformed timestamp value: %r", value)
        return None


def require_products(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """
    Validate and extract the products array from the source payload.

    Raises:
        RuntimeError: If products is missing or malformed.
    """
    products = payload.get("products")

    if products is None:
        raise RuntimeError("Source payload does not contain required key: products")

    if not isinstance(products, list):
        raise RuntimeError("Source key 'products' must be a list.")

    valid_products = []
    for index, product in enumerate(products):
        if not isinstance(product, dict):
            logging.warning("Skipping malformed product at index %s: expected object.", index)
            continue
        valid_products.append(product)

    if not valid_products:
        raise RuntimeError("No valid product objects found in source payload.")

    return valid_products


def transform_products(products: list[dict[str, Any]]) -> tuple[
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
    list[dict[str, Any]],
]:
    """
    Transform nested product JSON into structured relational-style tables.

    Returns:
        products_rows, review_rows, tag_rows, image_rows
    """
    product_rows: list[dict[str, Any]] = []
    review_rows: list[dict[str, Any]] = []
    tag_rows: list[dict[str, Any]] = []
    image_rows: list[dict[str, Any]] = []

    for product_index, product in enumerate(products):
        product_id = safe_int(product.get("id"))

        if product_id is None:
            logging.warning("Skipping product at index %s because id is missing or invalid.", product_index)
            continue

        dimensions = product.get("dimensions") or {}
        if not isinstance(dimensions, dict):
            logging.warning("Product %s has malformed dimensions; using null dimension fields.", product_id)
            dimensions = {}

        meta = product.get("meta") or {}
        if not isinstance(meta, dict):
            logging.warning("Product %s has malformed meta; using null meta fields.", product_id)
            meta = {}

        product_rows.append(
            {
                "product_id": product_id,
                "title": product.get("title") or "Unknown",
                "description": product.get("description"),
                "category": product.get("category") or "Unknown",
                "brand": product.get("brand") or "Unknown",
                "sku": product.get("sku"),
                "price": safe_float(product.get("price")),
                "discount_percentage": safe_float(product.get("discountPercentage")),
                "rating": safe_float(product.get("rating")),
                "stock": safe_int(product.get("stock")),
                "weight": safe_float(product.get("weight")),
                "dimension_width": safe_float(dimensions.get("width")),
                "dimension_height": safe_float(dimensions.get("height")),
                "dimension_depth": safe_float(dimensions.get("depth")),
                "warranty_information": product.get("warrantyInformation"),
                "shipping_information": product.get("shippingInformation"),
                "availability_status": product.get("availabilityStatus"),
                "return_policy": product.get("returnPolicy"),
                "minimum_order_quantity": safe_int(product.get("minimumOrderQuantity")),
                "created_at": normalize_iso_datetime(meta.get("createdAt")),
                "updated_at": normalize_iso_datetime(meta.get("updatedAt")),
                "barcode": meta.get("barcode"),
                "qr_code": meta.get("qrCode"),
                "thumbnail": product.get("thumbnail"),
            }
        )

        tags = product.get("tags") or []
        if isinstance(tags, list):
            for tag_sequence, tag in enumerate(tags, start=1):
                tag_rows.append(
                    {
                        "product_id": product_id,
                        "tag_sequence": tag_sequence,
                        "tag": str(tag) if tag is not None else None,
                    }
                )
        else:
            logging.warning("Product %s has malformed tags; expected list.", product_id)

        images = product.get("images") or []
        if isinstance(images, list):
            for image_sequence, image_url in enumerate(images, start=1):
                image_rows.append(
                    {
                        "product_id": product_id,
                        "image_sequence": image_sequence,
                        "image_url": str(image_url) if image_url is not None else None,
                    }
                )
        else:
            logging.warning("Product %s has malformed images; expected list.", product_id)

        reviews = product.get("reviews") or []
        if isinstance(reviews, list):
            for review_sequence, review in enumerate(reviews, start=1):
                if not isinstance(review, dict):
                    logging.warning(
                        "Product %s review %s is malformed; expected object.",
                        product_id,
                        review_sequence,
                    )
                    continue

                review_rows.append(
                    {
                        "review_id": f"{product_id}-{review_sequence}",
                        "product_id": product_id,
                        "review_rating": safe_int(review.get("rating")),
                        "review_comment": review.get("comment"),
                        "review_date": normalize_iso_datetime(review.get("date")),
                        "reviewer_name": review.get("reviewerName"),
                        "reviewer_email": review.get("reviewerEmail"),
                    }
                )
        else:
            logging.warning("Product %s has malformed reviews; expected list.", product_id)

    return product_rows, review_rows, tag_rows, image_rows


def write_csv(path: Path, rows: list[dict[str, Any]], columns: list[str]) -> None:
    """Write rows to CSV using a fixed schema order."""
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="", encoding="utf-8") as output_file:
        writer = csv.DictWriter(output_file, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    logging.info("Wrote %s rows to %s", len(rows), path)


def validate_output_schema(output_dir: Path) -> None:
    """
    Verify that output CSV files exist and contain the expected header schema.

    Raises:
        RuntimeError: If a file is missing or has incorrect headers.
    """
    expected_files = {
        "products.csv": PRODUCT_COLUMNS,
        "product_reviews.csv": REVIEW_COLUMNS,
        "product_tags.csv": TAG_COLUMNS,
        "product_images.csv": IMAGE_COLUMNS,
    }

    for filename, expected_columns in expected_files.items():
        path = output_dir / filename
        if not path.exists():
            raise RuntimeError(f"Expected output file missing: {path}")

        with path.open("r", newline="", encoding="utf-8") as input_file:
            reader = csv.reader(input_file)
            actual_columns = next(reader, None)

        if actual_columns != expected_columns:
            raise RuntimeError(
                f"Schema mismatch for {filename}. "
                f"Expected={expected_columns}, Actual={actual_columns}"
            )

    logging.info("Output schema verification passed for all CSV files.")


def run_pipeline(limit: int, output_dir: Path, use_sample: bool = False) -> None:
    """Run full ingestion, transformation, load, and verification workflow."""
    if use_sample:
        logging.info("Using embedded sample payload for offline verification.")
        payload = SAMPLE_DATA
    else:
        payload = fetch_json(DEFAULT_SOURCE_URL.format(limit=limit))

    products = require_products(payload)
    product_rows, review_rows, tag_rows, image_rows = transform_products(products)

    if not product_rows:
        raise RuntimeError("Transformation produced zero product rows.")

    write_csv(output_dir / "products.csv", product_rows, PRODUCT_COLUMNS)
    write_csv(output_dir / "product_reviews.csv", review_rows, REVIEW_COLUMNS)
    write_csv(output_dir / "product_tags.csv", tag_rows, TAG_COLUMNS)
    write_csv(output_dir / "product_images.csv", image_rows, IMAGE_COLUMNS)

    validate_output_schema(output_dir)

    logging.info(
        "ETL completed successfully. products=%s reviews=%s tags=%s images=%s output_dir=%s",
        len(product_rows),
        len(review_rows),
        len(tag_rows),
        len(image_rows),
        output_dir,
    )


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Ingest nested product JSON from DummyJSON and transform it into structured CSV files."
    )
    parser.add_argument("--limit", type=int, default=30, help="Number of products to request from the API.")
    parser.add_argument("--output-dir", default="output", help="Directory where output CSV files will be written.")
    parser.add_argument(
        "--use-sample",
        action="store_true",
        help="Use embedded sample data instead of calling the public API. Useful for offline verification.",
    )
    return parser.parse_args()


def main() -> int:
    """Application entry point."""
    configure_logging()
    args = parse_args()

    try:
        run_pipeline(limit=args.limit, output_dir=Path(args.output_dir), use_sample=args.use_sample)
    except Exception as exc:
        logging.exception("ETL failed: %s", exc)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
