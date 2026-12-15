
# Mandatory fields for each entity.
REQUIRED_COLUMNS = {
    "customers": [
        "customer_id",
        "customer_name",
        "registration_date",
    ],
    "suppliers": [
        "supplier_id",
        "supplier_name",
        "supplier_status",
    ],
    "products": [
        "product_id",
        "product_name",
        "supplier_id",
        "unit_cost",
        "unit_price",
    ],
    "warehouses": [
        "warehouse_id",
        "warehouse_name",
        "warehouse_status",
    ],
    "orders": [
        "order_id",
        "customer_id",
        "order_date",
        "order_status",
    ],
    "order_items": [
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
    ],
    "shipments": [
        "shipment_id",
        "order_id",
        "warehouse_id",
        "shipment_date",
        "shipment_status",
    ],
    "shipment_events": [
        "event_id",
        "shipment_id",
        "event_type",
        "event_time",
    ],
    "invoices": [
        "invoice_id",
        "order_id",
        "invoice_date",
        "invoice_amount",
    ],
    "payments": [
        "payment_id",
        "invoice_id",
        "payment_amount",
        "payment_status",
    ],
}


# Allowed business statuses.

ALLOWED_VALUES = {
    "supplier_status": [
        "ACTIVE",
        "INACTIVE",
    ],
    "warehouse_status": [
        "ACTIVE",
        "INACTIVE",
    ],
    "order_status": [
        "CANCELLED",
        "DELIVERED",
        "NEW",
        "PROCESSING",
        "SHIPPED",
    ],
    "shipment_status": [
        "DELAYED",
        "DELIVERED",
        "IN_TRANSIT",
    ],
    "invoice_status": [
        "OVERDUE",
        "PAID",
        "PENDING",
    ],
    "payment_status": [
        "FAILED",
        "PENDING",
        "SUCCESS",
    ],
}


# Numeric validation rules.
NUMERIC_RULES = {
    "customers": {
        "credit_limit": {"min": 0},
    },
    "products": {
        "unit_cost": {"min": 0},
        "unit_price": {"min": 0},
    },
    "order_items": {
        "quantity": {"min": 1},
        "unit_price": {"min": 0},
        "discount_amount": {"min": 0},
    },
    "invoices": {
        "invoice_amount": {"min": 0},
    },
    "payments": {
        "payment_amount": {"min": 0},
    },
}


# Date relationship rules.
DATE_RULES = {
    "shipments": [
        ("expected_delivery_date", "shipment_date"),
        ("actual_delivery_date", "shipment_date"),
    ],
    "invoices": [
        ("due_date", "invoice_date"),
    ],
}


# Foreign key relationships.
FOREIGN_KEYS = {
    "products": {
        "supplier_id": ("suppliers", "supplier_id"),
    },
    "orders": {
        "customer_id": ("customers", "customer_id"),
    },
    "order_items": {
        "order_id": ("orders", "order_id"),
        "product_id": ("products", "product_id"),
    },
    "shipments": {
        "order_id": ("orders", "order_id"),
        "warehouse_id": ("warehouses", "warehouse_id"),
    },
    "shipment_events": {
        "shipment_id": ("shipments", "shipment_id"),
    },
    "invoices": {
        "order_id": ("orders", "order_id"),
    },
    "payments": {
        "invoice_id": ("invoices", "invoice_id"),
    },
}
