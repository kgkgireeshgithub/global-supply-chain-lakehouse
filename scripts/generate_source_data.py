
from __future__ import annotations

import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

SEED = 42
random.seed(SEED)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_ROOT = PROJECT_ROOT / "data" / "raw"

BATCH_NAMES = ("batch_001", "batch_002")
BASE_DATE = date(2025, 1, 1)

COUNTRIES = ["India", "USA", "Germany", "UK", "Singapore", "Japan"]
CURRENCIES = ["INR", "USD", "EUR", "GBP", "SGD", "JPY"]
STATUSES = ["NEW", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"]


def random_date(start: date, end: date) -> str:
    days = (end - start).days
    return (start + timedelta(days=random.randint(0, days))).isoformat()


def split_into_batches(rows: list[dict]) -> tuple[list[dict], list[dict]]:
    midpoint = len(rows) // 2
    return rows[:midpoint], rows[midpoint:]


def write_csv(
    system: str,
    entity: str,
    batch_name: str,
    rows: list[dict],
) -> None:
    if not rows:
        return

    output_dir = RAW_ROOT / system / entity
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / f"{batch_name}.csv"

    with output_file.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    print(f"Created: {output_file.relative_to(PROJECT_ROOT)} ({len(rows)} rows)")


def save_entity(system: str, entity: str, rows: list[dict]) -> None:
    batch_1, batch_2 = split_into_batches(rows)
    write_csv(system, entity, BATCH_NAMES[0], batch_1)
    write_csv(system, entity, BATCH_NAMES[1], batch_2)


# ---------------------------------------------------------
# 1. Customers - CRM
# ---------------------------------------------------------

customers = []

for i in range(1, 101):
    customers.append({
        "customer_id": f"CUST{i:04d}",
        "customer_name": f"Customer {i}",
        "email": f"customer{i}@example.com",
        "phone": f"+91-90000{i:05d}",
        "country": random.choice(COUNTRIES),
        "city": random.choice(["Hyderabad", "Mumbai", "Berlin", "London", "New York"]),
        "customer_segment": random.choice(["SMB", "ENTERPRISE", "CONSUMER"]),
        "registration_date": random_date(BASE_DATE, date(2025, 6, 30)),
        "credit_limit": round(random.uniform(10000, 100000), 2),
        "is_active": random.choice([True, True, True, False]),
    })

# Intentional data-quality issues
customers[5]["email"] = ""
customers[12]["country"] = "USA "
customers.append(customers[20].copy())  # Duplicate business key

save_entity("crm", "customers", customers)


# ---------------------------------------------------------
# 2. Suppliers - ERP
# ---------------------------------------------------------

suppliers = []

for i in range(1, 16):
    suppliers.append({
        "supplier_id": f"SUP{i:03d}",
        "supplier_name": f"Supplier {i}",
        "country": random.choice(COUNTRIES),
        "contact_email": f"supplier{i}@example.com",
        "supplier_status": random.choice(["ACTIVE", "ACTIVE", "INACTIVE"]),
        "onboarded_date": random_date(BASE_DATE, date(2025, 3, 31)),
    })

save_entity("erp", "suppliers", suppliers)


# ---------------------------------------------------------
# 3. Products - ERP
# ---------------------------------------------------------

products = []

for i in range(1, 61):
    products.append({
        "product_id": f"PROD{i:04d}",
        "product_name": f"Product {i}",
        "category": random.choice(["Electronics", "Furniture", "Industrial", "Apparel"]),
        "supplier_id": random.choice(suppliers)["supplier_id"],
        "unit_cost": round(random.uniform(10, 1000), 2),
        "unit_price": round(random.uniform(50, 2000), 2),
        "currency_code": random.choice(CURRENCIES),
        "is_active": random.choice([True, True, False]),
        "launch_date": random_date(BASE_DATE, date(2025, 6, 30)),
    })

save_entity("erp", "products", products)


# ---------------------------------------------------------
# 4. Warehouses - WMS
# ---------------------------------------------------------

warehouses = []

for i in range(1, 9):
    warehouses.append({
        "warehouse_id": f"WH{i:03d}",
        "warehouse_name": f"Warehouse {i}",
        "country": random.choice(COUNTRIES),
        "city": random.choice(["Hyderabad", "Mumbai", "Berlin", "London"]),
        "warehouse_status": random.choice(["ACTIVE", "ACTIVE", "INACTIVE"]),
    })

save_entity("wms", "warehouses", warehouses)


# ---------------------------------------------------------
# 5. Orders - ERP
# ---------------------------------------------------------

orders = []

for i in range(1, 241):
    order_date = date(2025, 1, 1) + timedelta(days=random.randint(0, 180))

    orders.append({
        "order_id": f"ORD{i:05d}",
        "customer_id": random.choice(customers[:100])["customer_id"],
        "order_date": order_date.isoformat(),
        "order_status": random.choice(STATUSES),
        "currency_code": random.choice(CURRENCIES),
        "sales_channel": random.choice(["WEB", "MOBILE", "B2B", "RETAIL"]),
    })

save_entity("erp", "orders", orders)


# ---------------------------------------------------------
# 6. Order Items - ERP
# ---------------------------------------------------------

order_items = []
item_counter = 1

for order in orders:
    number_of_items = random.randint(1, 4)

    for _ in range(number_of_items):
        product = random.choice(products)

        order_items.append({
            "order_item_id": f"ITEM{item_counter:06d}",
            "order_id": order["order_id"],
            "product_id": product["product_id"],
            "quantity": random.randint(1, 10),
            "unit_price": product["unit_price"],
            "discount_amount": round(random.uniform(0, 50), 2),
        })

        item_counter += 1

# Intentional invalid quantity for data-quality handling
order_items[3]["quantity"] = 0

save_entity("erp", "order_items", order_items)


# ---------------------------------------------------------
# 7. Shipments - WMS
# ---------------------------------------------------------

shipments = []
shipment_counter = 1

for order in orders:
    number_of_shipments = random.choice([1, 1, 1, 2])

    for _ in range(number_of_shipments):
        shipment_date = date.fromisoformat(order["order_date"]) + timedelta(
            days=random.randint(1, 5)
        )

        expected_date = shipment_date + timedelta(days=random.randint(3, 10))
        actual_date = expected_date + timedelta(days=random.randint(-2, 5))

        shipments.append({
            "shipment_id": f"SHIP{shipment_counter:05d}",
            "order_id": order["order_id"],
            "warehouse_id": random.choice(warehouses)["warehouse_id"],
            "shipment_date": shipment_date.isoformat(),
            "expected_delivery_date": expected_date.isoformat(),
            "actual_delivery_date": actual_date.isoformat(),
            "shipment_status": random.choice(["IN_TRANSIT", "DELIVERED", "DELAYED"]),
            "carrier_name": random.choice(["DHL", "FedEx", "BlueDart", "UPS"]),
            "tracking_number": f"TRK{shipment_counter:08d}",
        })

        shipment_counter += 1

save_entity("wms", "shipments", shipments)


# ---------------------------------------------------------
# 8. Shipment Events - Logistics
# ---------------------------------------------------------

shipment_events = []
event_counter = 1

for shipment in shipments:
    event_types = [
        "PICKED_UP",
        "IN_TRANSIT",
        "ARRIVED_AT_HUB",
        "OUT_FOR_DELIVERY",
        "DELIVERED",
    ]

    shipment_date = date.fromisoformat(shipment["shipment_date"])

    for event_type in random.sample(event_types, k=random.randint(2, 4)):
        event_date = shipment_date + timedelta(days=random.randint(0, 8))

        shipment_events.append({
            "event_id": f"EVT{event_counter:06d}",
            "shipment_id": shipment["shipment_id"],
            "source_event_id": f"SRC_EVT{event_counter:06d}",
            "event_type": event_type,
            "event_time": datetime(
                event_date.year,
                event_date.month,
                event_date.day,
                random.randint(0, 23),
                random.randint(0, 59),
            ).isoformat(),
            "event_location": random.choice(["Hyderabad", "Mumbai", "Berlin", "London"]),
            "event_description": f"Shipment event: {event_type}",
        })

        event_counter += 1

save_entity("logistics", "shipment_events", shipment_events)


# ---------------------------------------------------------
# 9. Invoices - ERP
# ---------------------------------------------------------

invoices = []

for i, order in enumerate(orders, start=1):
    invoice_date = date.fromisoformat(order["order_date"]) + timedelta(days=1)

    invoices.append({
        "invoice_id": f"INV{i:05d}",
        "order_id": order["order_id"],
        "invoice_date": invoice_date.isoformat(),
        "due_date": (invoice_date + timedelta(days=30)).isoformat(),
        "invoice_amount": round(random.uniform(500, 15000), 2),
        "currency_code": order["currency_code"],
        "invoice_status": random.choice(["PAID", "PENDING", "OVERDUE"]),
    })

save_entity("erp", "invoices", invoices)


# ---------------------------------------------------------
# 10. Payments - ERP
# ---------------------------------------------------------

payments = []
payment_counter = 1

for invoice in invoices:
    number_of_payments = random.choice([1, 1, 2])

    for _ in range(number_of_payments):
        payment_date = date.fromisoformat(invoice["invoice_date"]) + timedelta(
            days=random.randint(1, 35)
        )

        payments.append({
            "payment_id": f"PAY{payment_counter:06d}",
            "invoice_id": invoice["invoice_id"],
            "payment_date": payment_date.isoformat(),
            "payment_amount": round(
                invoice["invoice_amount"] / number_of_payments, 2
            ),
            "payment_method": random.choice(["CARD", "BANK_TRANSFER", "UPI"]),
            "payment_status": random.choice(["SUCCESS", "SUCCESS", "PENDING", "FAILED"]),
            "transaction_reference": f"TXN{payment_counter:08d}",
        })

        payment_counter += 1

save_entity("erp", "payments", payments)


# ---------------------------------------------------------
# Summary
# ---------------------------------------------------------

print("\nSource data generation completed.")
print(f"Raw data location: {RAW_ROOT}")
print(f"Random seed: {SEED}")
print(f"Customers: {len(customers)}")
print(f"Suppliers: {len(suppliers)}")
print(f"Products: {len(products)}")
print(f"Warehouses: {len(warehouses)}")
print(f"Orders: {len(orders)}")
print(f"Order items: {len(order_items)}")
print(f"Shipments: {len(shipments)}")
print(f"Shipment events: {len(shipment_events)}")
print(f"Invoices: {len(invoices)}")
print(f"Payments: {len(payments)}")
