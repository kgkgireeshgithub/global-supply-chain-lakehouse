# Global Supply Chain & Revenue Intelligence Platform

# Entity Relationship Design

## 1. Document Information

| Attribute | Details |
|---|---|
| Project Name | Global Supply Chain & Revenue Intelligence Platform |
| Document Name | Entity Relationship Design |
| Version | 1.0 |
| Status | Initial Design |
| Data Model | Relational Business Data Model |
| Total Core Entities | 10 |
| Architecture | Lakehouse – Bronze, Silver, Gold |

---

## 2. Purpose

This document defines the relationships between the ten core business entities in the Global Supply Chain & Revenue Intelligence Platform.

The purpose is to establish:

- Entity relationships and cardinality.
- Primary key and foreign key dependencies.
- Referential integrity requirements.
- Parent-child relationships.
- Transaction and event relationships.
- Handling of partial shipments and payments.
- Handling of late-arriving shipment events.
- Data modeling constraints for analytical processing.

The relationship design will guide source dataset generation, Silver layer transformations and Gold layer analytical modeling.

---

## 3. Entity Inventory

The platform contains ten core entities.

| No. | Entity | Entity Type | Primary Key |
|---:|---|---|---|
| 1 | Customers | Master | customer_id |
| 2 | Suppliers | Master | supplier_id |
| 3 | Products | Master | product_id |
| 4 | Warehouses | Master | warehouse_id |
| 5 | Orders | Transaction | order_id |
| 6 | Order Items | Transaction Detail | order_item_id |
| 7 | Shipments | Transaction | shipment_id |
| 8 | Shipment Events | Event History | event_id |
| 9 | Invoices | Transaction | invoice_id |
| 10 | Payments | Transaction | payment_id |

---

## 4. Entity Relationship Diagram

The following ER diagram represents the initial logical relationship model.

```mermaid
erDiagram

    CUSTOMERS ||--o{ ORDERS : places

    SUPPLIERS ||--o{ PRODUCTS : supplies

    ORDERS ||--|{ ORDER_ITEMS : contains

    PRODUCTS ||--o{ ORDER_ITEMS : included_in

    ORDERS ||--o{ SHIPMENTS : fulfilled_by

    WAREHOUSES ||--o{ SHIPMENTS : dispatches

    SHIPMENTS ||--o{ SHIPMENT_EVENTS : tracked_by

    ORDERS ||--o{ INVOICES : billed_by

    INVOICES ||--o{ PAYMENTS : receives

    CUSTOMERS {
        string customer_id PK
        string customer_name
        string country
        string customer_segment
    }

    SUPPLIERS {
        string supplier_id PK
        string supplier_name
        string country
        string supplier_status
    }

    PRODUCTS {
        string product_id PK
        string supplier_id FK
        string product_name
        decimal unit_cost
    }

    WAREHOUSES {
        string warehouse_id PK
        string warehouse_name
        string country
    }

    ORDERS {
        string order_id PK
        string customer_id FK
        date order_date
        string order_status
    }

    ORDER_ITEMS {
        string order_item_id PK
        string order_id FK
        string product_id FK
        int quantity
        decimal unit_price
    }

    SHIPMENTS {
        string shipment_id PK
        string order_id FK
        string warehouse_id FK
        date shipment_date
        string shipment_status
    }

    SHIPMENT_EVENTS {
        string event_id PK
        string shipment_id FK
        string event_status
        timestamp event_time
    }

    INVOICES {
        string invoice_id PK
        string order_id FK
        decimal invoice_amount
    }

    PAYMENTS {
        string payment_id PK
        string invoice_id FK
        decimal payment_amount
        timestamp payment_date
    }
```

---

## 5. Relationship Definitions

### 5.1 Customers → Orders

**Relationship:** One-to-Many (1:N)

**Primary Key:** Customers.customer_id

**Foreign Key:** Orders.customer_id

**Business Meaning:**

One customer can place multiple orders. Each order belongs to one customer.

**Example:**

| customer_id | customer_name |
|---|---|
| CUST001 | ABC Retail |
| CUST002 | Global Traders |

Orders:

| order_id | customer_id |
|---|---|
| ORD001 | CUST001 |
| ORD002 | CUST001 |
| ORD003 | CUST002 |

Customer CUST001 has placed two orders.

**Data Integrity Rules:**

- customer_id must be unique in Customers.
- Orders.customer_id must reference an existing customer.
- An order cannot be assigned to multiple customers.
- A customer may exist without placing any orders.

---

### 5.2 Suppliers → Products

**Relationship:** One-to-Many (1:N)

**Primary Key:** Suppliers.supplier_id

**Foreign Key:** Products.supplier_id

**Business Meaning:**

One supplier can supply multiple products. Each product has one primary supplier in the initial model.

**Example:**

| supplier_id | supplier_name |
|---|---|
| SUP001 | ABC Manufacturing |
| SUP002 | Global Components |

Products:

| product_id | supplier_id |
|---|---|
| PROD001 | SUP001 |
| PROD002 | SUP001 |
| PROD003 | SUP002 |

**Data Integrity Rules:**

- supplier_id must be unique in Suppliers.
- Products.supplier_id must reference an existing supplier.
- Every product must have one primary supplier in the initial model.

**Design Limitation:**

If one product can be supplied by multiple suppliers, introduce a Supplier_Product bridge entity.

---

### 5.3 Orders → Order Items

**Relationship:** One-to-Many (1:N)

**Primary Key:** Orders.order_id

**Foreign Key:** Order_Items.order_id

**Business Meaning:**

One order can contain multiple product lines. Each order item belongs to exactly one order.

**Example:**

| order_id | order_date |
|---|---|
| ORD001 | 2026-01-10 |

Order Items:

| order_item_id | order_id | product_id | quantity |
|---|---|---|---:|
| ITEM001 | ORD001 | PROD001 | 5 |
| ITEM002 | ORD001 | PROD002 | 3 |
| ITEM003 | ORD001 | PROD003 | 2 |

**Data Integrity Rules:**

- Every order item must reference an existing order.
- An order item cannot exist independently of its parent order.
- An order should contain at least one order item before it is considered valid for fulfilment.

**Analytical Importance:**

Order Items is the primary source for product-level quantity and line-level revenue calculations.

---

### 5.4 Products → Order Items

**Relationship:** One-to-Many (1:N)

**Primary Key:** Products.product_id

**Foreign Key:** Order_Items.product_id

**Business Meaning:**

One product can appear in multiple order items across different customer orders.

Each order item references one product.

**Data Integrity Rules:**

- product_id must be unique in Products.
- Order_Items.product_id must reference a valid product.
- Historical transaction unit_price must remain unchanged when the product master price changes.

**Analytical Importance:**

This relationship enables:

- Product-level revenue analysis.
- Category-level sales analysis.
- Product demand analysis.
- Quantity sold calculations.

---

### 5.5 Orders → Shipments

**Relationship:** One-to-Many (1:N)

**Primary Key:** Orders.order_id

**Foreign Key:** Shipments.order_id

**Business Meaning:**

One order can be fulfilled through multiple shipments.

This supports partial fulfilment scenarios where products are dispatched separately.

**Example:**

| order_id | shipment_id | shipment_status |
|---|---|---|
| ORD001 | SHIP001 | DELIVERED |
| ORD001 | SHIP002 | IN_TRANSIT |

One order has two shipments with different statuses.

**Data Integrity Rules:**

- Every shipment must reference an existing order.
- A shipment belongs to one order in the initial model.
- Multiple shipments may reference the same order.
- Shipment status must be independently maintained for each shipment.

**Analytical Importance:**

This relationship enables:

- Shipment fulfilment analysis.
- Partial shipment identification.
- Delivery performance measurement.
- Order-to-shipment reconciliation.

---

### 5.6 Warehouses → Shipments

**Relationship:** One-to-Many (1:N)

**Primary Key:** Warehouses.warehouse_id

**Foreign Key:** Shipments.warehouse_id

**Business Meaning:**

One warehouse can dispatch multiple shipments.

Each shipment is dispatched from one warehouse in the initial model.

**Data Integrity Rules:**

- warehouse_id must be unique.
- Shipments.warehouse_id must reference an existing warehouse.
- Historical shipment records must retain their original warehouse reference.

**Analytical Importance:**

This relationship supports warehouse-level shipment performance and operational analysis.

---

### 5.7 Shipments → Shipment Events

**Relationship:** One-to-Many (1:N)

**Primary Key:** Shipments.shipment_id

**Foreign Key:** Shipment_Events.shipment_id

**Business Meaning:**

One shipment can generate multiple tracking events during its transportation lifecycle.

**Example:**

| shipment_id | event_id | event_status | event_location |
|---|---|---|---|
| SHIP001 | EVT001 | PICKED_UP | Chennai |
| SHIP001 | EVT002 | IN_TRANSIT | Bengaluru |
| SHIP001 | EVT003 | OUT_FOR_DELIVERY | Hyderabad |
| SHIP001 | EVT004 | DELIVERED | Hyderabad |

**Data Integrity Rules:**

- Every shipment event must reference a valid shipment.
- One shipment can have multiple events.
- Event history must be retained.
- Event timestamps must be validated.
- Duplicate source events must be identified.

**Important Data Engineering Scenario: Late-Arriving Events**

Suppose a shipment has already been marked as DELIVERED, but an earlier IN_TRANSIT event arrives later from the source system.

The pipeline must:

1. Identify the event using its source event identifier.
2. Validate the referenced shipment.
3. Detect duplicate events.
4. Preserve the original event timestamp.
5. Process the event without overwriting other event history.
6. Calculate shipment status using the appropriate event-time and business rules.

**Analytical Importance:**

This relationship enables shipment tracking, delivery duration calculations and logistics event analysis.

---

### 5.8 Orders → Invoices

**Relationship:** One-to-Many (1:N)

**Primary Key:** Orders.order_id

**Foreign Key:** Invoices.order_id

**Business Meaning:**

One order may generate multiple invoices under the assumed billing model.

Each invoice belongs to one order.

**Example:**

| order_id | invoice_id | invoice_amount |
|---|---|---:|
| ORD001 | INV001 | 5000.00 |
| ORD001 | INV002 | 3000.00 |

**Data Integrity Rules:**

- Every invoice must reference an existing order.
- Every invoice must have a unique invoice_id.
- Multiple invoices may reference the same order.
- Invoice amounts must be reconciled against applicable order values and billing adjustments.

**Analytical Importance:**

This relationship enables invoice-level billing analysis and order-to-invoice reconciliation.

---

### 5.9 Invoices → Payments

**Relationship:** One-to-Many (1:N)

**Primary Key:** Invoices.invoice_id

**Foreign Key:** Payments.invoice_id

**Business Meaning:**

One invoice can receive multiple payment transactions.

This supports partial payments, payment retries and multiple successful transactions.

**Example:**

| invoice_id | payment_id | payment_amount | payment_status |
|---|---|---:|---|
| INV001 | PAY001 | 2000.00 | SUCCESS |
| INV001 | PAY002 | 1500.00 | SUCCESS |
| INV001 | PAY003 | 1500.00 | PENDING |

**Data Integrity Rules:**

- Every payment must reference an existing invoice.
- Each payment must have a unique payment_id.
- Successful, pending and failed payments must remain distinguishable.
- Only successful payments should contribute to collected payment totals.
- Duplicate payment transactions must be detected.

**Analytical Importance:**

This relationship enables:

- Total successful payment calculation.
- Outstanding balance calculation.
- Payment failure analysis.
- Invoice reconciliation.

---

## 6. Relationship Summary

| No. | Parent Entity | Child Entity | Relationship | Foreign Key |
|---:|---|---|---|---|
| 1 | Customers | Orders | 1:N | Orders.customer_id |
| 2 | Suppliers | Products | 1:N | Products.supplier_id |
| 3 | Orders | Order Items | 1:N | Order_Items.order_id |
| 4 | Products | Order Items | 1:N | Order_Items.product_id |
| 5 | Orders | Shipments | 1:N | Shipments.order_id |
| 6 | Warehouses | Shipments | 1:N | Shipments.warehouse_id |
| 7 | Shipments | Shipment Events | 1:N | Shipment_Events.shipment_id |
| 8 | Orders | Invoices | 1:N | Invoices.order_id |
| 9 | Invoices | Payments | 1:N | Payments.invoice_id |

**Total relationships: 9**

---

## 7. Referential Integrity Strategy

Referential integrity ensures that child records reference valid parent records.

### 7.1 Parent-Child Validation

The following validations must be implemented during Silver layer processing.

| Child Table | Validation | Invalid Scenario |
|---|---|---|
| Orders | customer_id exists in Customers | Unknown customer |
| Products | supplier_id exists in Suppliers | Unknown supplier |
| Order Items | order_id exists in Orders | Unknown order |
| Order Items | product_id exists in Products | Unknown product |
| Shipments | order_id exists in Orders | Unknown order |
| Shipments | warehouse_id exists in Warehouses | Unknown warehouse |
| Shipment Events | shipment_id exists in Shipments | Unknown shipment |
| Invoices | order_id exists in Orders | Unknown order |
| Payments | invoice_id exists in Invoices | Unknown invoice |

### 7.2 Invalid Foreign Key Handling

When a child record references a missing parent:

1. Identify the invalid foreign key.
2. Capture the source record and validation error.
3. Route the invalid record to the Quarantine layer.
4. Record the ingestion batch identifier.
5. Retain the original source data for investigation.
6. Reprocess the record when the missing parent becomes available, subject to business rules.

### 7.3 Important Design Consideration

A source system may deliver child records before parent records.

For example:

- An order arrives before its customer master record.
- A shipment event arrives before the shipment record.

The pipeline must not permanently discard such records. It should support controlled reprocessing.

---

## 8. Cardinality and Optionality

The initial relationship model uses the following cardinalities.

| Notation | Meaning |
|---|---|
| 1:1 | One parent record relates to one child record |
| 1:N | One parent record can relate to multiple child records |
| 0:N | A parent may have zero or multiple child records |
| 1:1..N | A parent must have at least one child record |

Important distinctions:

- A customer may exist without orders.
- A supplier may exist without products.
- A warehouse may exist without shipments.
- An order should contain at least one order item before fulfilment.
- A shipment may exist before its first tracking event arrives.
- An invoice may exist before receiving any payment.
- A payment cannot exist without an invoice.

The logical ER diagram expresses the intended business relationships. Actual enforcement and validation will be implemented in the data processing layers.

---

## 9. Handling Special Business Scenarios

### 9.1 Partial Order Fulfilment

An order containing multiple products may be fulfilled through multiple shipments.

Example:

Order ORD001:

- Product A: 10 units.
- Product B: 5 units.

Shipment SHIP001:

- Product A: 6 units.

Shipment SHIP002:

- Product A: 4 units.
- Product B: 5 units.

**Current model limitation:**

The initial ten-entity model associates shipments with orders, but it does not identify individual products and quantities within each shipment.

**Future enhancement:**

Introduce a Shipment_Items entity containing:

- shipment_item_id
- shipment_id
- order_item_id
- shipped_quantity

This will support item-level fulfilment and quantity reconciliation.

### 9.2 Partial Payments

An invoice of 10,000 may receive multiple payments.

Example:

| Payment | Amount | Status |
|---|---:|---|
| PAY001 | 3,000 | SUCCESS |
| PAY002 | 2,000 | SUCCESS |
| PAY003 | 5,000 | PENDING |

Successful payment total = 5,000.

Outstanding balance = 10,000 - 5,000 = 5,000.

Pending payments must not be counted as collected revenue or successful collections.

### 9.3 Late-Arriving Shipment Events

Shipment event data may arrive after the corresponding shipment record.

The processing framework must support:

- Event deduplication.
- Event-time preservation.
- Parent shipment validation.
- Late event ingestion.
- Historical event retention.
- Controlled reprocessing.

### 9.4 Historical Master Data Changes

Customer, Supplier and Product attributes may change over time.

The analytical Silver layer will implement SCD Type 2 for the selected dimensions.

Fact and transaction records must be associated with the appropriate historical dimension version when historical reporting requires it.

---

## 10. Relationship Mapping to Lakehouse Layers

| Layer | Relationship Handling |
|---|---|
| Bronze | Preserve source records and original business identifiers |
| Silver | Validate parent-child relationships and resolve invalid references |
| Silver | Apply SCD Type 2 to selected master entities |
| Silver | Deduplicate transaction and event records |
| Gold | Join business entities for analytical reporting |
| Gold | Generate customer, product, shipment and payment KPIs |

Relationships will be validated during Silver processing rather than relying exclusively on database-level foreign key constraints.

---

## 11. Design Decisions and Limitations

| No. | Design Decision            | Reason                                |
|----:|----------------------------|---------------------------------------|
| 1 | Customers and Orders use 1:N | One customer can place multiple orders |
| 2 | Orders and Order Items use 1:N | An order can contain multiple product lines |
| 3 | Suppliers and Products use 1:N | One primary supplier per product in initial model |
| 4 | Orders and Shipments use 1:N | Supports partial shipment scenarios |
| 5 | Shipments and Shipment Events use 1:N | Preserves tracking history |
| 6 | Orders and Invoices use 1:N | Supports multiple invoices per order |
| 7 | Invoices and Payments use 1:N | Supports partial payments |
| 8 | Shipment Items excluded initially | Scope limitation; item-level allocation is a future enhancement |
| 9 | Supplier-Product bridge excluded initially | Multiple supplier mapping is a future enhancement |

---

## 12. Document Completion Status

| Requirement                  | Status      |
|---                           |--          -|
| Ten core entities identified | Documented |
| Nine relationships defined | Documented |
| Primary key references identified | Documented |
| Foreign key references identified | Documented |
| Relationship cardinality defined | Documented |
| ER diagram created | Documented |
| Referential integrity rules defined | Documented |
| Late-arriving event scenario documented | Documented |
| Partial shipment scenario documented | Documented |
| Partial payment scenario documented | Documented |
| Future modeling limitations identified | Documented |
| Physical database constraints implemented | Pending |
| Relationships validated using actual datasets | Pending |

---

## 13. Next Document

The next document is:

`docs/data_model/data_dictionary.md`

It will define every column in all ten entities, including:

- Column name.
- Data type.
- Primary key and foreign key indicators.
- Nullable rules.
- Business descriptions.
- Validation rules.
- SCD Type 2 metadata.
- Source and target mapping considerations.

**Document Status:** Initial Entity Relationship Design – Version 1.0
