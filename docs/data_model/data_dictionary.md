    # Global Supply Chain & Revenue Intelligence Platform

# Data Dictionary

## 1. Document Information

| Attribute | Details |
|---|---|
| Project Name | Global Supply Chain & Revenue Intelligence Platform |
| Document Name | Data Dictionary |
| Version | 1.0 |
| Status | Initial Logical Schema |
| Total Core Entities | 10 |
| Processing Engine | Apache Spark / PySpark |
| Storage Format | Delta Lake |
| Architecture | Bronze, Silver, Gold |

---

## 2. Purpose

This document defines the column-level structure of all ten core business entities.

It establishes:

- Column names and definitions.
- Logical data types.
- Primary key and foreign key definitions.
- Nullable and NOT NULL rules.
- Business validation rules.
- Source system metadata requirements.
- SCD Type 2 metadata requirements.
- Data quality expectations.

This dictionary acts as the reference for source dataset generation, PySpark schema definitions, Silver transformations and Gold analytical models.

## 3. Data Type Conventions

The following logical data types will be used.

| Logical Data Type | Description | PySpark Data Type |
|---|---|---|
| STRING | Text and business identifiers | StringType |
| INT | Whole numbers | IntegerType |
| BIGINT | Large whole numbers | LongType |
| DECIMAL(18,2) | Monetary values | DecimalType(18,2) |
| DECIMAL(10,4) | Precision-based numeric values | DecimalType(10,4) |
| DATE | Business calendar date | DateType |
| TIMESTAMP | Date and time | TimestampType |
| BOOLEAN | True or false value | BooleanType |

**Important:** These are logical target types. Actual source files may contain values represented as strings. Explicit type conversion and validation will be performed during Silver processing.

## 4. Naming Conventions

| Object | Convention | Example |
|---|---|---|
| Tables | snake_case | order_items |
| Columns | snake_case | customer_id |
| Primary Keys | entity_id | customer_id |
| Foreign Keys | referenced_entity_id | supplier_id |
| Boolean Columns | is_ / has_ prefix | is_current |
| Date Columns | date suffix | order_date |
| Timestamp Columns | _at suffix | created_at |
| Monetary Columns | descriptive amount suffix | invoice_amount |

## 5. Common Metadata Columns

The following metadata fields should be captured wherever supported by the source and ingestion process.

| Column | Data Type | Nullable | Description |
|---|---|---|---|
| source_system | STRING | NO | Identifies the originating source system |
| source_file_name | STRING | YES | Original source filename |
| ingestion_timestamp | TIMESTAMP | NO | Timestamp when the record entered the platform |
| ingestion_batch_id | STRING | NO | Unique ingestion batch identifier |
| record_hash | STRING | YES | Hash used for change detection or comparison |
| created_at | TIMESTAMP | YES | Source record creation timestamp |
| updated_at | TIMESTAMP | YES | Source record last update timestamp |

These are platform metadata fields. They are not necessarily native business columns in every source system.

---

# 6. Entity-Level Data Dictionary

## 6.1 Customers

**Table Name:** customers

**Table Grain:** One row per customer business identifier in the source master. In the SCD Type 2 Silver dimension, multiple historical versions may exist for the same business identifier.

**Primary Key:** customer_id in the source master; customer_sk in the SCD Type 2 target dimension.

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| customer_id | STRING | NO | Business Key | Unique customer identifier | Must not be NULL or duplicate |
| customer_name | STRING | NO | - | Customer's registered or display name | Must not be blank |
| email | STRING | YES | - | Customer email address | Validate email format when present |
| phone | STRING | YES | - | Customer contact number | Validate permitted phone format |
| address | STRING | YES | - | Customer street address | Trim whitespace |
| city | STRING | YES | - | Customer city | Standardize naming |
| state | STRING | YES | - | Customer state or province | Standardize naming |
| country | STRING | NO | - | Customer country | Must match standardized country values |
| customer_segment | STRING | YES | - | Business customer classification | Validate against approved segment values |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp when provided |
| updated_at | TIMESTAMP | YES | - | Source last update timestamp | Must not precede created_at when both exist |

**SCD Type 2 Target Columns**

| Column Name | Data Type | Nullable | Description | Validation Rule |
|---|---|---|---|---|
| customer_sk | BIGINT | NO | Surrogate key for customer version | Unique |
| effective_start_date | TIMESTAMP | NO | Start of historical validity | Must be valid |
| effective_end_date | TIMESTAMP | NO | End of historical validity | Greater than start date |
| is_current | BOOLEAN | NO | Identifies current customer version | Only one current version per customer_id |

**SCD Tracking:** customer_name, address, city, state, country and customer_segment are initial tracked attributes. Email and phone can be tracked depending on business requirements.

---

## 6.2 Suppliers

**Table Name:** suppliers

**Table Grain:** One row per supplier business identifier in the source master.

**Primary Key:** supplier_id

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| supplier_id | STRING | NO | Business Key | Unique supplier identifier | Must not be NULL or duplicate |
| supplier_name | STRING | NO | - | Supplier organization name | Must not be blank |
| contact_email | STRING | YES | - | Supplier contact email | Validate email format |
| phone | STRING | YES | - | Supplier contact number | Validate format when present |
| country | STRING | NO | - | Supplier country | Standardized country values |
| supplier_status | STRING | NO | - | Supplier operational status | Approved status values only |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp |
| updated_at | TIMESTAMP | YES | - | Source update timestamp | Valid timestamp |

**SCD Type 2 Target Columns**

| Column Name | Data Type | Nullable | Description |
|---|---|---|---|
| supplier_sk | BIGINT | NO | Supplier version surrogate key |
| effective_start_date | TIMESTAMP | NO | Version effective start |
| effective_end_date | TIMESTAMP | NO | Version effective end |
| is_current | BOOLEAN | NO | Current version indicator |

**SCD Tracking:** supplier_name, country and supplier_status. Other attributes can be tracked according to business requirements.

---

## 6.3 Products

**Table Name:** products

**Table Grain:** One row per product business identifier in the source master.

**Primary Key:** product_id

**Foreign Key:** supplier_id references suppliers.supplier_id.

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| product_id | STRING | NO | Business Key | Unique product identifier | Must not be NULL or duplicate |
| supplier_id | STRING | NO | FK | Primary supplier identifier | Must reference valid supplier |
| product_name | STRING | NO | - | Product name | Must not be blank |
| category | STRING | NO | - | Product category | Approved category values |
| unit_cost | DECIMAL(18,2) | NO | - | Product procurement cost | Must be greater than or equal to zero |
| unit_of_measure | STRING | NO | - | Product measurement unit | Approved unit values |
| product_status | STRING | NO | - | Product operational status | Approved status values |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp |
| updated_at | TIMESTAMP | YES | - | Source update timestamp | Valid timestamp |

**SCD Type 2 Target Columns**

| Column Name | Data Type | Nullable | Description |
|---|---|---|---|
| product_sk | BIGINT | NO | Product version surrogate key |
| effective_start_date | TIMESTAMP | NO | Version effective start |
| effective_end_date | TIMESTAMP | NO | Version effective end |
| is_current | BOOLEAN | NO | Current version indicator |

**SCD Tracking:** product_name, category, unit_cost, unit_of_measure and product_status.

---

## 6.4 Warehouses

**Table Name:** warehouses

**Table Grain:** One row per warehouse business identifier.

**Primary Key:** warehouse_id

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| warehouse_id | STRING | NO | Business Key | Unique warehouse identifier | Must not be NULL or duplicate |
| warehouse_name | STRING | NO | - | Warehouse name | Must not be blank |
| city | STRING | YES | - | Warehouse city | Standardized naming |
| state | STRING | YES | - | Warehouse state or province | Standardized naming |
| country | STRING | NO | - | Warehouse country | Standardized country values |
| warehouse_status | STRING | NO | - | Warehouse operational status | Approved status values |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp |
| updated_at | TIMESTAMP | YES | - | Source update timestamp | Valid timestamp |

**Optional SCD Type 2 Target Columns**

| Column Name | Data Type | Nullable | Description |
|---|---|---|---|
| warehouse_sk | BIGINT | NO | Warehouse version surrogate key |
| effective_start_date | TIMESTAMP | NO | Version effective start |
| effective_end_date | TIMESTAMP | NO | Version effective end |
| is_current | BOOLEAN | NO | Current version indicator |

---

## 6.5 Orders

**Table Name:** orders

**Table Grain:** One row per customer order.

**Primary Key:** order_id

**Foreign Key:** customer_id references customers.customer_id.

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| order_id | STRING | NO | PK | Unique order identifier | Must not be NULL or duplicate |
| customer_id | STRING | NO | FK | Customer placing the order | Must reference valid customer |
| order_date | DATE | NO | - | Order creation business date | Must be valid |
| order_status | STRING | NO | - | Current order processing status | Approved status values |
| currency_code | STRING | NO | - | Transaction currency | Valid ISO currency code |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp |
| updated_at | TIMESTAMP | YES | - | Source update timestamp | Valid timestamp |

**Business Rule:** The order header must not be used to calculate product-level revenue when the authoritative line-level amount exists in order_items.

---

## 6.6 Order Items

**Table Name:** order_items

**Table Grain:** One row per product line within an order.

**Primary Key:** order_item_id

**Foreign Keys:**
- order_id references orders.order_id.
- product_id references products.product_id.

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| order_item_id | STRING | NO | PK | Unique order line identifier | Must not be NULL or duplicate |
| order_id | STRING | NO | FK | Parent order identifier | Must reference valid order |
| product_id | STRING | NO | FK | Ordered product identifier | Must reference valid product |
| quantity | INT | NO | - | Number of units ordered | Must be greater than zero |
| unit_price | DECIMAL(18,2) | NO | - | Selling price per unit | Must be greater than or equal to zero |
| discount_amount | DECIMAL(18,2) | NO | - | Discount applied to order line | Must be greater than or equal to zero |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp |
| updated_at | TIMESTAMP | YES | - | Source update timestamp | Valid timestamp |

**Business Calculations:**

Gross Line Amount:

quantity × unit_price

Net Line Amount:

(quantity × unit_price) - discount_amount

**Additional Validation:**

discount_amount must not exceed gross line amount unless the business explicitly supports additional credits or adjustments.

---

## 6.7 Shipments

**Table Name:** shipments

**Table Grain:** One row per shipment.

**Primary Key:** shipment_id

**Foreign Keys:**
- order_id references orders.order_id.
- warehouse_id references warehouses.warehouse_id.

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| shipment_id | STRING | NO | PK | Unique shipment identifier | Must not be NULL or duplicate |
| order_id | STRING | NO | FK | Related customer order | Must reference valid order |
| warehouse_id | STRING | NO | FK | Dispatch warehouse | Must reference valid warehouse |
| shipment_date | DATE | NO | - | Shipment dispatch date | Must be valid |
| expected_delivery_date | DATE | YES | - | Expected delivery date | Must not precede shipment date |
| actual_delivery_date | DATE | YES | - | Actual delivery date | Must not precede shipment date |
| shipment_status | STRING | NO | - | Current shipment status | Approved status values |
| carrier_name | STRING | YES | - | Logistics carrier | Standardized carrier naming |
| tracking_number | STRING | YES | - | Carrier tracking identifier | Validate uniqueness according to carrier rules |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp |
| updated_at | TIMESTAMP | YES | - | Source update timestamp | Valid timestamp |

**Business Rule:** Shipment status history should be derived and validated against shipment events where appropriate.

---

## 6.8 Shipment Events

**Table Name:** shipment_events

**Table Grain:** One row per shipment tracking event.

**Primary Key:** event_id

**Foreign Key:** shipment_id references shipments.shipment_id.

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| event_id | STRING | NO | PK | Unique event identifier | Must not be NULL or duplicate |
| shipment_id | STRING | NO | FK | Related shipment | Must reference valid shipment |
| event_status | STRING | NO | - | Tracking event status | Approved event values |
| event_location | STRING | YES | - | Event location | Standardized location |
| event_time | TIMESTAMP | NO | - | Actual business event timestamp | Must be valid |
| event_description | STRING | YES | - | Additional event details | Trim whitespace |
| source_event_id | STRING | YES | - | Source-generated event identifier | Use for source-level deduplication |
| created_at | TIMESTAMP | YES | - | Source record creation timestamp | Valid timestamp |

**Data Engineering Considerations:**

- event_time represents business event time.
- ingestion_timestamp represents platform ingestion time.
- These timestamps must not be treated as interchangeable.
- Late-arriving events must retain their original event_time.
- Duplicate detection should use stable source identifiers when available.

---

## 6.9 Invoices

**Table Name:** invoices

**Table Grain:** One row per invoice.

**Primary Key:** invoice_id

**Foreign Key:** order_id references orders.order_id.

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| invoice_id | STRING | NO | PK | Unique invoice identifier | Must not be NULL or duplicate |
| order_id | STRING | NO | FK | Related customer order | Must reference valid order |
| invoice_date | DATE | NO | - | Invoice issue date | Must be valid |
| due_date | DATE | NO | - | Payment due date | Must not precede invoice date |
| invoice_amount | DECIMAL(18,2) | NO | - | Total invoice amount | Must be greater than or equal to zero |
| currency_code | STRING | NO | - | Invoice currency | Valid ISO currency code |
| invoice_status | STRING | NO | - | Invoice lifecycle status | Approved status values |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp |
| updated_at | TIMESTAMP | YES | - | Source update timestamp | Valid timestamp |

**Business Rule:** Payment reconciliation must be performed using invoice currency and successful payment transactions only.

---

## 6.10 Payments

**Table Name:** payments

**Table Grain:** One row per payment transaction.

**Primary Key:** payment_id

**Foreign Key:** invoice_id references invoices.invoice_id.

| Column Name | Data Type | Nullable | Key | Description | Validation Rule |
|---|---|---|---|---|---|
| payment_id | STRING | NO | PK | Unique payment identifier | Must not be NULL or duplicate |
| invoice_id | STRING | NO | FK | Related invoice | Must reference valid invoice |
| payment_date | TIMESTAMP | NO | - | Payment transaction timestamp | Must be valid |
| payment_amount | DECIMAL(18,2) | NO | - | Payment transaction amount | Must be greater than zero for successful payments |
| payment_method | STRING | YES | - | Payment method | Approved payment method values |
| payment_status | STRING | NO | - | Payment processing status | SUCCESS, PENDING or FAILED |
| transaction_reference | STRING | YES | - | External payment transaction reference | Validate duplicate references |
| created_at | TIMESTAMP | YES | - | Source creation timestamp | Valid timestamp |
| updated_at | TIMESTAMP | YES | - | Source update timestamp | Valid timestamp |

**Business Rule:**

Only successful payments contribute to collected payment totals.

Outstanding Balance:

invoice_amount - successful_payment_amount

Refunds, reversals and chargebacks are outside the initial model and require explicit treatment before they are included in financial reconciliation.

---

# 7. SCD Type 2 Standard Columns

SCD Type 2 metadata is maintained in the Silver dimension targets, not necessarily in the original source files.

| Column Name | Data Type | Nullable | Description | Validation Rule |
|---|---|---|---|---|
| surrogate_key | BIGINT | NO | Unique identifier for each dimension version | Unique |
| business_key | STRING | NO | Original source business identifier | Must not be NULL |
| effective_start_date | TIMESTAMP | NO | Start of version validity | Valid timestamp |
| effective_end_date | TIMESTAMP | NO | End of version validity | Greater than start date |
| is_current | BOOLEAN | NO | Identifies active version | Only one current version per business key |

**SCD Type 2 Target Dimensions:**

- dim_customers
- dim_suppliers
- dim_products
- dim_warehouses (optional)

The end-date convention will be finalized during implementation. The preferred approach is to use half-open validity intervals:

effective_start_date <= event_timestamp < effective_end_date

This prevents overlapping validity periods.

---

# 8. Data Quality and Nullability Standards

## 8.1 Mandatory Field Rules

The following columns must never be NULL in valid Silver records:

- All business primary keys.
- Mandatory foreign keys.
- Customer and supplier names.
- Product name and supplier identifier.
- Order date and order status.
- Order item quantity and unit price.
- Shipment date and shipment status.
- Shipment event identifier, shipment identifier and event time.
- Invoice identifier, order identifier and invoice amount.
- Payment identifier, invoice identifier, payment date and payment status.

## 8.2 Nullable Field Rules

Nullable fields are permitted where the business process may not provide the information.

Examples:

- Customer email.
- Customer phone.
- Shipment actual delivery date before delivery.
- Shipment tracking number before carrier assignment.
- Payment transaction reference when unavailable from the source.
- Invoice-related optional metadata.

NULL must not be replaced with arbitrary strings such as 'UNKNOWN' unless a documented business rule requires it.

## 8.3 Invalid Record Handling

Invalid records must be classified and routed to the Quarantine layer.

Example error categories:

| Error Code | Description |
|---|---|
| NULL_PRIMARY_KEY | Mandatory primary key is missing |
| DUPLICATE_BUSINESS_KEY | Duplicate business identifier |
| INVALID_FOREIGN_KEY | Referenced parent does not exist |
| INVALID_DATA_TYPE | Value cannot be converted to target type |
| INVALID_DATE | Invalid date or timestamp |
| NEGATIVE_AMOUNT | Monetary amount violates business rules |
| INVALID_STATUS | Status not present in approved values |
| INVALID_QUANTITY | Quantity is zero or negative |

---

# 9. Platform Metadata and Lineage

In addition to business fields, Bronze and Silver records should retain appropriate technical metadata.

| Column Name | Data Type | Layer | Purpose |
|---|---|---|---|
| source_system | STRING | Bronze | Source system identification |
| source_file_name | STRING | Bronze | Original file traceability |
| ingestion_timestamp | TIMESTAMP | Bronze | Platform ingestion time |
| ingestion_batch_id | STRING | Bronze/Silver | Batch-level traceability |
| record_hash | STRING | Silver | Change detection |
| processing_timestamp | TIMESTAMP | Silver/Gold | Processing execution time |
| data_quality_status | STRING | Silver | Record quality classification |
| data_quality_error | STRING | Silver/Quarantine | Validation failure details |

These technical fields should be added consistently through the reusable ingestion and transformation framework.

---

# 10. Data Dictionary Completion Status

| Requirement | Status |
|---|---|
| All ten entities documented | Documented |
| Column names defined | Documented |
| Logical data types defined | Documented |
| Primary keys identified | Documented |
| Foreign keys identified | Documented |
| Nullable rules defined | Documented |
| Business validation rules defined | Documented |
| SCD Type 2 metadata defined | Documented |
| Common metadata columns defined | Documented |
| PySpark schema implementation | Pending |
| Source-to-target mapping | Pending |
| Actual dataset validation | Pending |
| Physical Delta table creation | Pending |

---

# 11. Next Implementation Activities

After reviewing this data dictionary, the project will move to source dataset generation and schema implementation.

Planned activities:

1. Generate realistic CSV and JSON source datasets.
2. Define PySpark StructType schemas.
3. Implement source-level schema validation.
4. Implement primary key and foreign key checks.
5. Generate controlled duplicate and invalid records.
6. Create Bronze Delta ingestion.
7. Implement Silver transformations and SCD Type 2.
8. Validate output against the data dictionary.

**Document Status:** Initial Data Dictionary – Version 1.0