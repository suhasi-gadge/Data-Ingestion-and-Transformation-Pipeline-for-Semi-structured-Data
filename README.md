# Semi-structured Data ETL Pipeline

## Objective

This project implements a Python-based data ingestion and transformation pipeline for semi-structured JSON data.

The script ingests nested JSON from a public API, flattens nested objects, handles arrays as child tables, standardizes data types, handles missing values, and writes structured CSV outputs suitable for analytical databases.

## Public Dataset Source

**DummyJSON Products API**

```text
https://dummyjson.com/products?limit=30
```

The source JSON includes:

- A root-level `products` array
- Nested objects such as `dimensions` and `meta`
- Repeated arrays such as `tags`, `images`, and `reviews`

## Target Structured Schema

The source data is transformed into four relational-style CSV tables.

### 1. `products.csv`

Grain: one row per product.

| Column | Description |
|---|---|
| product_id | Product identifier |
| title | Product title |
| description | Product description |
| category | Product category |
| brand | Product brand, defaulted to `Unknown` if missing |
| sku | Stock keeping unit |
| price | Product price as float |
| discount_percentage | Discount percentage as float |
| rating | Average product rating as float |
| stock | Units in stock as integer |
| weight | Product weight as float |
| dimension_width | Flattened from `dimensions.width` |
| dimension_height | Flattened from `dimensions.height` |
| dimension_depth | Flattened from `dimensions.depth` |
| warranty_information | Warranty text |
| shipping_information | Shipping text |
| availability_status | Availability status |
| return_policy | Return policy |
| minimum_order_quantity | Minimum order quantity |
| created_at | Flattened from `meta.createdAt` |
| updated_at | Flattened from `meta.updatedAt` |
| barcode | Flattened from `meta.barcode` |
| qr_code | Flattened from `meta.qrCode` |
| thumbnail | Thumbnail URL |

### 2. `product_reviews.csv`

Grain: one row per product review.

| Column | Description |
|---|---|
| review_id | Generated review key using product id and sequence |
| product_id | Parent product identifier |
| review_rating | Review rating as integer |
| review_comment | Review comment |
| review_date | Normalized ISO timestamp |
| reviewer_name | Reviewer name |
| reviewer_email | Reviewer email |

### 3. `product_tags.csv`

Grain: one row per product tag.

| Column | Description |
|---|---|
| product_id | Parent product identifier |
| tag_sequence | Position of the tag within the source array |
| tag | Product tag |

### 4. `product_images.csv`

Grain: one row per product image URL.

| Column | Description |
|---|---|
| product_id | Parent product identifier |
| image_sequence | Position of the image within the source array |
| image_url | Product image URL |

## How Nested Structures Are Handled

| Source Structure | Handling |
|---|---|
| `dimensions.width`, `dimensions.height`, `dimensions.depth` | Flattened into product-level columns |
| `meta.createdAt`, `meta.updatedAt`, `meta.barcode`, `meta.qrCode` | Flattened into product-level columns |
| `tags[]` | Written to `product_tags.csv` |
| `images[]` | Written to `product_images.csv` |
| `reviews[]` | Written to `product_reviews.csv` |

## Error Handling

The script includes handling for:

- HTTP errors
- network failures
- request timeouts
- malformed JSON
- missing required root key: `products`
- malformed product records
- invalid numeric conversions
- malformed nested objects
- schema verification failures after output generation

## Run Instructions

### Online ingestion from public API

```bash
python semi_structured_etl.py --limit 30 --output-dir output
```

### Offline verification using embedded sample data

```bash
python semi_structured_etl.py --use-sample --output-dir output
```

## Expected Output

```text
output/products.csv
output/product_reviews.csv
output/product_tags.csv
output/product_images.csv
```

## Repository Submission Comment

```text
GitHub Repository Link:
<PASTE_YOUR_GITHUB_REPOSITORY_LINK_HERE>

I implemented a Python-based semi-structured ETL pipeline using the public DummyJSON Products API. The script ingests nested JSON, flattens nested objects, handles arrays as relational child tables, performs type conversions and missing-value handling, writes structured CSV outputs, and includes error handling for HTTP, network, malformed JSON, and schema validation issues.

Included files:
- semi_structured_etl.py
- output/products.csv
- output/product_reviews.csv
- output/product_tags.csv
- output/product_images.csv
- README.md
- validation_report.txt
```
