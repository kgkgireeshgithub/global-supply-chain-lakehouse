
import csv
import json
from collections import Counter
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_ROOT = PROJECT_ROOT / "data" / "raw"
REPORT_PATH = PROJECT_ROOT / "reports" / "source_validation_report.json"

# Minimum columns needed for this project's initial source validation.
ENTITY_CONFIG = {
    "crm/customers": {
        "required_columns": ["customer_id"],
        "primary_key": "customer_id",
    },
    "erp/suppliers": {
        "required_columns": ["supplier_id"],
        "primary_key": "supplier_id",
    },
    "erp/products": {
        "required_columns": ["product_id", "supplier_id"],
        "primary_key": "product_id",
    },
    "wms/warehouses": {
        "required_columns": ["warehouse_id"],
        "primary_key": "warehouse_id",
    },
    "erp/orders": {
        "required_columns": ["order_id", "customer_id"],
        "primary_key": "order_id",
    },
    "erp/order_items": {
        "required_columns": ["order_id", "product_id", "quantity"],
        "primary_key": "order_item_id",
    },
    "wms/shipments": {
        "required_columns": ["shipment_id", "order_id", "warehouse_id"],
        "primary_key": "shipment_id",
    },
    "logistics/shipment_events": {
        "required_columns": ["shipment_id"],
        "primary_key": None,
    },
    "erp/invoices": {
        "required_columns": ["invoice_id", "order_id"],
        "primary_key": "invoice_id",
    },
    "erp/payments": {
        "required_columns": ["payment_id", "invoice_id"],
        "primary_key": "payment_id",
    },
}

# Foreign-key relationships to validate across source datasets.
FOREIGN_KEYS = [
    ("erp/products", "supplier_id", "erp/suppliers", "supplier_id"),
    ("erp/orders", "customer_id", "crm/customers", "customer_id"),
    ("erp/order_items", "order_id", "erp/orders", "order_id"),
    ("erp/order_items", "product_id", "erp/products", "product_id"),
    ("wms/shipments", "order_id", "erp/orders", "order_id"),
    ("wms/shipments", "warehouse_id", "wms/warehouses", "warehouse_id"),
    ("logistics/shipment_events", "shipment_id", "wms/shipments", "shipment_id"),
    ("erp/invoices", "order_id", "erp/orders", "order_id"),
    ("erp/payments", "invoice_id", "erp/invoices", "invoice_id"),
]


def load_entity(entity_path):
    """Load all CSV batches for one entity."""
    folder = RAW_ROOT / entity_path
    files = sorted(folder.glob("batch_*.csv"))

    rows = []
    file_details = []
    errors = []
    warnings = []
    readable_file_count = 0

    for file_path in files:
        if file_path.stat().st_size == 0:
            errors.append(f"Empty file: {file_path.relative_to(PROJECT_ROOT)}")
            continue

        try:
            with file_path.open("r", encoding="utf-8-sig", newline="") as file:
                while True:
                    position = file.tell()
                    line = file.readline()

                    if not line:
                        break

                    if line.strip():
                        file.seek(position)
                        break

                reader = csv.DictReader(file)

                if not reader.fieldnames:
                    errors.append(f"Missing CSV header: {file_path.name}")
                    continue

                file_rows = list(reader)
                readable_file_count += 1
                rows.extend(file_rows)

                file_details.append({
                    "file": file_path.name,
                    "row_count": len(file_rows),
                    "columns": reader.fieldnames,
                })

        except (OSError, UnicodeDecodeError, csv.Error) as exc:
            errors.append(f"Could not read {file_path.name}: {exc}")

    return rows, file_details, errors, warnings, len(files), readable_file_count


def validate():
    report = {
        "project": "Global Supply Chain & Revenue Intelligence Platform",
        "validation_type": "Raw source data validation",
        "entities": {},
        "referential_integrity": [],
        "summary": {},
    }

    entity_rows = {}
    total_discovered_files = 0
    total_readable_files = 0
    total_rows = 0
    total_errors = 0
    total_warnings = 0

    # 1. File, schema, primary-key and basic data-quality checks.
    for entity_path, config in ENTITY_CONFIG.items():
        rows, file_details, errors, warnings, discovered_count, readable_count = load_entity(entity_path)
        entity_rows[entity_path] = rows

        total_discovered_files += discovered_count
        total_readable_files += readable_count
        total_rows += len(rows)

        available_columns = set()
        for detail in file_details:
            available_columns.update(detail["columns"])

        missing_columns = [
            column for column in config["required_columns"]
            if column not in available_columns
        ]

        if missing_columns:
            errors.append(f"Missing required columns: {missing_columns}")

        # Detect duplicate primary-key values across both batches.
        primary_key = config["primary_key"]
        if primary_key and primary_key in available_columns:
            key_values = [
                row.get(primary_key, "").strip()
                for row in rows
                if row.get(primary_key, "").strip()
            ]
            duplicates = [
                key for key, count in Counter(key_values).items()
                if count > 1
            ]

            if duplicates:
                warnings.append(
                    f"Duplicate {primary_key} values: "
                    f"{len(duplicates)} duplicate key(s)"
                )

        # Count blank fields. Blank fields may be valid for optional columns.
        blank_field_count = sum(
            1
            for row in rows
            for value in row.values()
            if value is None or not value.strip()
        )

        if blank_field_count:
            warnings.append(
                f"Found {blank_field_count} blank field value(s). "
                "Review nullability before treating these as errors."
            )

        # Check known intentional quality issues.
        if entity_path == "crm/customers":
            blank_emails = sum(
                1 for row in rows
                if not row.get("email", "").strip()
            )
            if blank_emails:
                warnings.append(
                    f"Blank customer email values: {blank_emails}"
                )

            country_whitespace = sum(
                1 for row in rows
                if row.get("country", "") != row.get("country", "").strip()
            )
            if country_whitespace:
                warnings.append(
                    f"Country values with leading/trailing spaces: "
                    f"{country_whitespace}"
                )

        if entity_path == "erp/order_items":
            invalid_quantities = []
            for row_number, row in enumerate(rows, start=1):
                try:
                    if float(row.get("quantity", "")) <= 0:
                        invalid_quantities.append(row_number)
                except (TypeError, ValueError):
                    invalid_quantities.append(row_number)

            if invalid_quantities:
                warnings.append(
                    f"Zero, negative or non-numeric quantity values: "
                    f"{len(invalid_quantities)}"
                )

        report["entities"][entity_path] = {
            "file_count": len(file_details),
            "files": file_details,
            "row_count": len(rows),
            "required_columns": config["required_columns"],
            "errors": errors,
            "warnings": warnings,
        }

        total_errors += len(errors)
        total_warnings += len(warnings)

    # 2. Referential-integrity checks.
    for child_path, child_column, parent_path, parent_column in FOREIGN_KEYS:
        child_rows = entity_rows.get(child_path, [])
        parent_rows = entity_rows.get(parent_path, [])

        parent_values = {
            row.get(parent_column, "").strip()
            for row in parent_rows
            if row.get(parent_column, "").strip()
        }

        missing_references = [
            row.get(child_column, "").strip()
            for row in child_rows
            if row.get(child_column, "").strip()
            and row.get(child_column, "").strip() not in parent_values
        ]

        blank_references = sum(
            1 for row in child_rows
            if not row.get(child_column, "").strip()
        )

        fk_result = {
            "relationship": (
                f"{child_path}.{child_column} -> "
                f"{parent_path}.{parent_column}"
            ),
            "invalid_reference_count": len(missing_references),
            "blank_reference_count": blank_references,
            "status": "PASS" if not missing_references else "FAIL",
        }

        if missing_references:
            fk_result["sample_invalid_values"] = missing_references[:5]
            total_errors += 1

        if blank_references:
            fk_result["status"] = (
                "REVIEW" if not missing_references else "FAIL"
            )

        report["referential_integrity"].append(fk_result)

    # 3. Overall result.
    report["summary"] = {
        "discovered_csv_files": total_discovered_files,
        "readable_csv_files": total_readable_files,
        "total_rows": total_rows,
        "entity_count": len(ENTITY_CONFIG),
        "error_count": total_errors,
        "warning_count": total_warnings,
        "overall_status": "PASS" if total_errors == 0 else "FAIL",
        "note": (
            "Warnings include intentional source-data quality issues. "
            "They are reported, not automatically corrected."
        ),
    }

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(
        json.dumps(report, indent=4),
        encoding="utf-8",
    )

    # 4. Console output.
    print("\n========== RAW SOURCE DATA VALIDATION ==========")

    for entity_path, result in report["entities"].items():
        print(
            f"{entity_path:<32} "
            f"Rows: {result['row_count']:<5} "
            f"Files: {result['file_count']}"
        )

        for error in result["errors"]:
            print(f"  ERROR: {error}")

        for warning in result["warnings"]:
            print(f"  WARNING: {warning}")

    print("\n---------- REFERENTIAL INTEGRITY ----------")
    for result in report["referential_integrity"]:
        print(
            f"{result['status']:<6} "
            f"{result['relationship']} "
            f"(invalid: {result['invalid_reference_count']}, "
            f"blank: {result['blank_reference_count']})"
        )

    print("\n---------- SUMMARY ----------")
    for key, value in report["summary"].items():
        print(f"{key}: {value}")

    print(f"\nDetailed report saved to: {REPORT_PATH}")
    print("================================================\n")

    return 0 if total_errors == 0 else 1


if __name__ == "__main__":
    raise SystemExit(validate())
