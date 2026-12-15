# Global Supply Chain & Revenue Intelligence Platform

## 1. Document Information

| Attribute | Details |
|---|---|
| Project Name | Global Supply Chain & Revenue Intelligence Platform |
| Document | Business Data Model |
| Version | 1.0 |
| Status | Initial Design |
| Architecture | Lakehouse – Bronze, Silver, Gold |
| Processing Engine | Apache Spark / PySpark |
| Storage Format | Delta Lake |
| Database Model | Relational Business Data Model |

---

## 2. Business Overview

### 2.1 Business Problem

Global supply chain operations involve multiple business functions, including customer management, supplier management, product procurement, order processing, warehouse operations, shipment tracking, invoicing and payment collection.

These functions often generate data through independent source systems and different file formats.

This creates several data management challenges:

- Customer information may differ across source systems.
- Duplicate orders and transaction records may occur.
- Shipment information may arrive later than order information.
- Customer and product attributes may change over time.
- Multiple shipments may be required to fulfil a single order.
- An invoice may receive multiple partial payments.
- Revenue and payment figures may not reconcile.
- Business reporting may become inconsistent when data quality is poor.

### 2.2 Business Objective

The objective of this project is to build a centralized Data Engineering platform that integrates supply chain data and produces reliable business-ready datasets.

The platform should support:

1. Centralized ingestion from multiple source systems.
2. Historical data preservation.
3. Data validation and standardization.
4. Duplicate detection and removal.
5. Historical attribute tracking using SCD Type 2.
6. Incremental data processing.
7. Shipment and order monitoring.
8. Revenue and payment reconciliation.
9. Business KPI generation.
10. Reliable analytical reporting.

---

## 3. Project Scope

### 3.1 In Scope

The initial implementation covers the following business domains:

| Business Domain | Description |
|---|---|
| Customer Management | Customer master information and historical changes |
| Supplier Management | Supplier details and supplier relationships |
| Product Management | Product information, pricing and supplier mapping |
| Warehouse Management | Warehouse master information |
| Order Management | Customer orders and order line items |
| Shipment Management | Shipment records and tracking events |
| Invoice Management | Customer billing information |
| Payment Management | Payment transactions and reconciliation |

### 3.2 Out of Scope – Initial Version

The following features may be introduced in future enhancements:

- Multiple suppliers for a single product through a supplier-product bridge table.
- Detailed shipment line items and item-level shipment allocation.
- Inventory stock movement and warehouse bin management.
- Purchase order management.
- Returns and refund processing.
- Tax calculation and multi-currency exchange rate management.
- Full financial accounting and general ledger.

These exclusions are deliberate scope decisions, not unsupported capabilities.

---

## 4. Business Data Model

The initial business model contains ten core entities.

### 4.1 Entity Summary

| No. | Entity | Entity Type | Table Grain |
|---:|---|---|---|
| 1 | Customers | Master | One row per customer business identifier |
| 2 | Suppliers | Master | One row per supplier business identifier |
| 3 | Products | Master | One row per product business identifier |
| 4 | Warehouses | Master | One row per warehouse business identifier |
| 5 | Orders | Transaction | One row per customer order |
| 6 | Order Items | Transaction Detail | One row per product line within an order |
| 7 | Shipments | Transaction | One row per shipment |
| 8 | Shipment Events | Event / Transaction History | One row per shipment tracking event |
| 9 | Invoices | Transaction | One row per invoice |
| 10 | Payments | Transaction | One row per payment transaction |

### 4.2 Entity Definitions

#### Entity 1: Customers

**Business Purpose:** Maintain customer master information for order processing, customer analytics and revenue reporting.

**Primary Key:** `customer_id`

**Important Attributes:**
- customer_id
- customer_name
- email
- phone
- address
- city
- state
- country
- customer_segment
- created_at
- updated_at

**Table Grain:** One record per customer business identifier.

**Business Rules:**
- Every customer must have a unique customer_id.
- Customer name cannot be NULL.
- Country must follow the standardized country naming convention.
- Changes to selected customer attributes must be historically tracked.
- Historical customer versions must remain available for analytical reporting.

**SCD Type 2:** Required.

#### Entity 2: Suppliers

**Business Purpose:** Maintain supplier master information to identify the organizations supplying products.

**Primary Key:** `supplier_id`

**Important Attributes:**
- supplier_id
- supplier_name
- contact_email
- phone
- country
- supplier_status
- created_at
- updated_at

**Table Grain:** One record per supplier business identifier.

**Business Rules:**
- Every supplier must have a unique supplier_id.
- Supplier name cannot be NULL.
- Supplier status must follow approved business values.
- Supplier attribute changes must be historically traceable.

**SCD Type 2:** Required for selected supplier attributes.

#### Entity 3: Products

**Business Purpose:** Maintain product master information used in order processing, pricing and revenue analysis.

**Primary Key:** `product_id`

**Foreign Key:** `supplier_id` references Suppliers.

**Important Attributes:**
- product_id
- supplier_id
- product_name
- category
- unit_cost
- unit_of_measure
- product_status
- created_at
- updated_at

**Table Grain:** One record per product business identifier.

**Business Rules:**
- Every product must have a unique product_id.
- Every product must reference a valid primary supplier.
- Product name cannot be NULL.
- Unit cost must not be negative.
- Product category must follow standardized business values.
- Changes to product attributes must be historically traceable.

**SCD Type 2:** Required.

#### Entity 4: Warehouses

**Business Purpose:** Maintain warehouse information used for shipment dispatch and logistics analysis.

**Primary Key:** `warehouse_id`

**Important Attributes:**
- warehouse_id
- warehouse_name
- city
- state
- country
- warehouse_status
- created_at
- updated_at

**Table Grain:** One record per warehouse business identifier.

**Business Rules:**
- Every warehouse must have a unique warehouse_id.
- Warehouse name cannot be NULL.
- Country and location attributes must follow standard naming conventions.
- Inactive warehouses must remain available for historical reporting.

**SCD Type 2:** Optional enhancement for historical warehouse attribute tracking.

#### Entity 5: Orders

**Business Purpose:** Store customer order header information.

**Primary Key:** `order_id`

**Foreign Key:** `customer_id` references Customers.

**Important Attributes:**
- order_id
- customer_id
- order_date
- order_status
- currency_code
- created_at
- updated_at

**Table Grain:** One record per customer order.

**Business Rules:**
- Every order must have a unique order_id.
- Every order must reference a valid customer.
- Order date cannot be NULL.
- Order status must follow approved business values.
- An order may contain multiple order items.
- An order may be fulfilled through multiple shipments.
- An order may have multiple invoices, subject to the business billing rules.

**SCD Type 2:** Not required for the initial order transaction model. Changes should be captured through transaction history or audit metadata where required.

#### Entity 6: Order Items

**Business Purpose:** Store individual product lines belonging to customer orders.

**Primary Key:** `order_item_id`

**Foreign Keys:**
- `order_id` references Orders.
- `product_id` references Products.

**Important Attributes:**
- order_item_id
- order_id
- product_id
- quantity
- unit_price
- discount_amount
- created_at
- updated_at

**Table Grain:** One record per product line within an order.

**Business Rules:**
- Every order item must have a unique order_item_id.
- Every order item must reference a valid order.
- Every order item must reference a valid product.
- Quantity must be greater than zero.
- Unit price must not be negative.
- Discount amount cannot be negative.
- Historical order item prices must not be overwritten when product master prices change.

**Revenue Calculation:**

`Gross Line Amount = quantity × unit_price`

`Net Line Amount = Gross Line Amount - discount_amount`

**SCD Type 2:** Not required for the initial transaction model.

#### Entity 7: Shipments

**Business Purpose:** Maintain shipment information associated with customer orders and warehouse dispatch operations.

**Primary Key:** `shipment_id`

**Foreign Keys:**
- `order_id` references Orders.
- `warehouse_id` references Warehouses.

**Important Attributes:**
- shipment_id
- order_id
- warehouse_id
- shipment_date
- expected_delivery_date
- actual_delivery_date
- shipment_status
- carrier_name
- tracking_number
- created_at
- updated_at

**Table Grain:** One record per shipment.

**Business Rules:**
- Every shipment must have a unique shipment_id.
- Every shipment must reference a valid order.
- Every shipment must reference a valid warehouse.
- One order may have multiple shipments.
- Shipment status changes must be traceable through Shipment Events.
- Actual delivery date must not precede shipment date.

**SCD Type 2:** Not required for the initial shipment transaction model.

#### Entity 8: Shipment Events

**Business Purpose:** Maintain shipment tracking history and provide visibility into shipment status changes.

**Primary Key:** `event_id`

**Foreign Key:** `shipment_id` references Shipments.

**Important Attributes:**
- event_id
- shipment_id
- event_status
- event_location
- event_time
- event_description
- source_event_id
- created_at

**Table Grain:** One record per shipment tracking event.

**Business Rules:**
- Every event must have a unique event_id.
- Every event must reference a valid shipment.
- Event timestamp cannot be NULL.
- Multiple events may exist for one shipment.
- Events may arrive out of chronological order.
- Duplicate source events must be detected.
- Historical event records must not be overwritten.

**SCD Type 2:** Not required. This entity itself maintains event history.

#### Entity 9: Invoices

**Business Purpose:** Maintain billing records generated against customer orders.

**Primary Key:** `invoice_id`

**Foreign Key:** `order_id` references Orders.

**Important Attributes:**
- invoice_id
- order_id
- invoice_date
- due_date
- invoice_amount
- currency_code
- invoice_status
- created_at
- updated_at

**Table Grain:** One record per invoice.

**Business Rules:**
- Every invoice must have a unique invoice_id.
- Every invoice must reference a valid order.
- Invoice amount cannot be negative.
- Due date must not precede invoice date.
- An order may have multiple invoices under the assumed billing model.
- Invoice amounts must be reconciled with applicable order items and billing adjustments.

**SCD Type 2:** Not required for the initial transaction model.

#### Entity 10: Payments

**Business Purpose:** Maintain payment transactions received against customer invoices.

**Primary Key:** `payment_id`

**Foreign Key:** `invoice_id` references Invoices.

**Important Attributes:**
- payment_id
- invoice_id
- payment_date
- payment_amount
- payment_method
- payment_status
- transaction_reference
- created_at
- updated_at

**Table Grain:** One record per payment transaction.

**Business Rules:**
- Every payment must have a unique payment_id.
- Every payment must reference a valid invoice.
- Payment amount must be greater than zero for successful payment transactions.
- An invoice may receive multiple partial payments.
- Failed and pending payment records must remain distinguishable from successful payments.
- Duplicate payment transactions must be detected using transaction references and source identifiers.

**SCD Type 2:** Not required for the initial transaction model.

---

## 5. Primary Key and Foreign Key Strategy

### 5.1 Primary Key Strategy

The initial source-level model uses business identifiers as primary keys.

| Entity | Primary Key |
|---|---|
| Customers | customer_id |
| Suppliers | supplier_id |
| Products | product_id |
| Warehouses | warehouse_id |
| Orders | order_id |
| Order Items | order_item_id |
| Shipments | shipment_id |
| Shipment Events | event_id |
| Invoices | invoice_id |
| Payments | payment_id |

In the analytical Silver and Gold layers, surrogate keys may be introduced for dimensions that require historical versioning.

### 5.2 Foreign Key Relationships

| Child Entity | Foreign Key | Parent Entity | Parent Key |
|---|---|---|---|
| Products | supplier_id | Suppliers | supplier_id |
| Orders | customer_id | Customers | customer_id |
| Order Items | order_id | Orders | order_id |
| Order Items | product_id | Products | product_id |
| Shipments | order_id | Orders | order_id |
| Shipments | warehouse_id | Warehouses | warehouse_id |
| Shipment Events | shipment_id | Shipments | shipment_id |
| Invoices | order_id | Orders | order_id |
| Payments | invoice_id | Invoices | invoice_id |

Foreign key integrity will be validated during Silver layer processing.

---

## 6. Slowly Changing Dimension Strategy

The platform must preserve historical changes in selected master data.

### 6.1 SCD Type 2 Candidates

| Entity | SCD Type 2 | Reason |
|---|---|---|
| Customers | Yes | Customer address, segment and location changes |
| Products | Yes | Product category, cost and descriptive attribute changes |
| Suppliers | Yes | Supplier country, status and business attribute changes |
| Warehouses | Optional | Warehouse location and operational status changes |

### 6.2 SCD Type 2 Metadata

The applicable Silver dimension tables will maintain:

| Column | Purpose |
|---|---|
| surrogate_key | Unique identifier for each historical dimension version |
| business_key | Original source business identifier |
| effective_start_date | Date from which the version is valid |
| effective_end_date | Date until which the version is valid |
| is_current | Identifies the currently active version |

### 6.3 SCD Type 2 Processing Rules

1. New business keys must create new dimension records.
2. Unchanged records must not create unnecessary new versions.
3. Changed tracked attributes must expire the existing current record.
4. A new record must be inserted with updated attributes.
5. The previous version must remain available.
6. Only one current record should exist for each business key.
7. Historical reporting must use the appropriate dimension version.

---

## 7. Core Business Rules

### 7.1 Customer and Order Rules

- An order must belong to a valid customer.
- A customer may place multiple orders.
- Customer master changes must not rewrite historical transaction values.

### 7.2 Order and Product Rules

- An order must contain at least one order item.
- Each order item must reference a valid product.
- Quantity must be positive.
- The transaction unit price must be preserved independently of current product master pricing.

### 7.3 Shipment Rules

- An order may be fulfilled through multiple shipments.
- A shipment must reference a valid order and warehouse.
- Shipment tracking events must be retained as historical events.
- Late-arriving shipment events must be processed without losing historical information.

### 7.4 Invoice and Payment Rules

- An invoice must reference a valid order.
- An invoice may receive multiple payments.
- Successful payments must be distinguished from failed and pending transactions.
- Outstanding balance must be calculated using successful payments only.

`Outstanding Balance = Invoice Amount - Successful Payment Amount`

### 7.5 Data Quality Rules

- Business identifiers must not be NULL.
- Duplicate business identifiers must be detected.
- Mandatory foreign keys must reference valid parent records.
- Dates and timestamps must be valid.
- Monetary values must use fixed-precision decimal types.
- Invalid records must be routed to the Quarantine layer.
- Source records must retain sufficient metadata for traceability.

---

## 8. Business Assumptions and Design Decisions

The initial implementation uses the following explicit assumptions.

| No. | Assumption | Design Impact |
|---:|---|---|
| 1 | Each product has one primary supplier | Products contains supplier_id directly |
| 2 | One order can contain multiple order items | Orders and Order Items are separate entities |
| 3 | One order can be fulfilled through multiple shipments | Shipments references order_id |
| 4 | One shipment can generate multiple tracking events | Shipment Events references shipment_id |
| 5 | One order can have multiple invoices | Invoices references order_id |
| 6 | One invoice can receive multiple payments | Payments references invoice_id |
| 7 | Source business identifiers are available | Business keys are retained |
| 8 | Customer, product and supplier attributes may change | SCD Type 2 is implemented |
| 9 | Shipment events may arrive late or out of order | Event-time processing is required |
| 10 | Multiple currencies may exist | Monetary amounts require currency_code |
| 11 | Source data may contain duplicates and invalid records | Data quality and quarantine processing are required |
| 12 | Source systems may provide different update timestamps | Incremental ingestion must account for source-specific metadata |

### 8.1 Known Modeling Limitations

The first version intentionally excludes two additional entities:

**Supplier-Product Bridge**

The initial model supports one primary supplier per product. If multiple suppliers can provide the same product, a bridge entity will be required.

**Shipment Items**

The initial model tracks shipments at order level. It does not independently identify which order items and quantities are included in each shipment. Item-level shipment allocation will require an additional Shipment Items entity.

These limitations must be considered when implementing detailed procurement and fulfilment analytics.

---

## 9. Data Processing Architecture Mapping

The business entities will flow through the following lakehouse layers.

| Layer | Responsibility | Example |
|---|---|---|
| Bronze | Preserve source data and ingestion metadata | Raw customer, order and shipment files |
| Silver | Validate, standardize, deduplicate and apply historical processing | Clean customer dimension and valid orders |
| Gold | Produce business-level analytical datasets | Revenue, shipment performance and payment KPIs |

### 9.1 Planned Gold Business Metrics

The following metrics will be developed in later implementation phases:

- Total order value.
- Net revenue.
- Revenue by customer and country.
- Revenue by product and category.
- Total shipments.
- On-time delivery percentage.
- Average delivery duration.
- Outstanding invoice balance.
- Successful payment amount.
- Customer order frequency.
- Supplier performance.
- Revenue reconciliation exceptions.

Metric definitions and calculation rules will be documented separately before Gold implementation.

---

## 10. Step 6.7 Design Completion Status

This document establishes the initial business model. It does not mean the complete data model has been implemented or validated.

| Requirement | Status |
|---|---|
| Ten core entities identified | Documented |
| Entity business purpose defined | Documented |
| Table grain defined | Documented |
| Primary keys identified | Documented |
| Foreign key relationships identified | Documented |
| SCD Type 2 candidates identified | Documented |
| Business rules established | Documented |
| Business assumptions recorded | Documented |
| Detailed column data types and nullable rules | Pending Data Dictionary |
| ER diagram finalization | Pending Entity Relationships document |
| Physical schema implementation | Pending |
| Source dataset validation | Pending |

---

## 11. Next Documentation

The next document is:

`docs/data_model/entity_relationships.md`

It will contain the finalized ER diagram, relationship cardinalities, referential integrity rules and handling of partial shipments, partial payments and late-arriving events.

**Document Status:** Initial Business Data Model – Version 1.0
