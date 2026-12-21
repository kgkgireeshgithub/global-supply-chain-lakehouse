import unittest

from datetime import date
from pyspark.sql import functions as F

from src.ingestion.bronze_ingestion import create_spark_session
from src.transformations.gold_date_dimension import build_date_dimension
from config.gold_schemas import DATE_DIMENSION_SCHEMA


class GoldDateDimensionTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session()
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.df = build_date_dimension(
            spark=self.spark,
            start_date="2025-01-01",
            end_date="2026-12-31",
        )

    def test_expected_date_coverage(self):
        self.assertEqual(self.df.count(), 730)

        result = self.df.agg(
            {"full_date": "min"}
        ).first()[0]

        self.assertEqual(result, date(2025, 1, 1))

        result = self.df.agg(
            {"full_date": "max"}
        ).first()[0]

        self.assertEqual(result, date(2026, 12, 31))

    def test_date_key_uniqueness(self):
        duplicate_keys = (
            self.df
            .groupBy("date_key")
            .count()
            .filter("count > 1")
            .count()
        )

        self.assertEqual(duplicate_keys, 0)

    def test_full_date_uniqueness(self):
        duplicate_dates = (
            self.df
            .groupBy("full_date")
            .count()
            .filter("count > 1")
            .count()
        )

        self.assertEqual(duplicate_dates, 0)

    def test_date_continuity(self):
        distinct_dates = self.df.select("full_date").distinct().count()
        total_dates = self.df.count()

        self.assertEqual(distinct_dates, total_dates)

    def test_leap_year(self):
        import calendar

        # 2025 is not a leap year.
        self.assertFalse(calendar.isleap(2025))

        # 2024 is a leap year.
        self.assertTrue(calendar.isleap(2024))

        leap_df = build_date_dimension(
            self.spark,
            "2024-02-28",
            "2024-03-01",
        )

        self.assertEqual(leap_df.count(), 3)

        self.assertEqual(
            leap_df.filter(
                "full_date = DATE '2024-02-29'"
            ).count(),
            1,
        )
    def test_fiscal_year_boundaries(self):
        records = {
            row.full_date: row
            for row in self.df.filter(
                """
                full_date IN (
                    DATE '2025-03-31',
                    DATE '2025-04-01',
                    DATE '2025-06-30',
                    DATE '2025-07-01',
                    DATE '2025-10-01',
                    DATE '2026-01-01',
                    DATE '2026-03-31'
                )
                """
            ).collect()
        }

        march_2025 = records[date(2025, 3, 31)]
        april_2025 = records[date(2025, 4, 1)]
        june_2025 = records[date(2025, 6, 30)]
        july_2025 = records[date(2025, 7, 1)]
        october_2025 = records[date(2025, 10, 1)]
        january_2026 = records[date(2026, 1, 1)]
        march_2026 = records[date(2026, 3, 31)]

        self.assertEqual(march_2025.fiscal_year, 2025)
        self.assertEqual(april_2025.fiscal_year, 2026)

        self.assertEqual(april_2025.fiscal_month_number, 1)
        self.assertEqual(june_2025.fiscal_quarter, 1)
        self.assertEqual(july_2025.fiscal_quarter, 2)
        self.assertEqual(october_2025.fiscal_quarter, 3)
        self.assertEqual(january_2026.fiscal_quarter, 4)

        self.assertEqual(march_2026.fiscal_year, 2026)
        self.assertEqual(march_2026.fiscal_month_number, 12)

    def test_schema_matches_expected_schema(self):
        actual_fields = [
        (field.name, field.dataType)
        for field in self.df.schema.fields
        ]

        expected_fields = [
            (field.name, field.dataType)
            for field in DATE_DIMENSION_SCHEMA.fields
        ]

        self.assertEqual(actual_fields, expected_fields)

        # Validate that actual data contains no NULL values.
        null_counts = self.df.select([
            F.count(
                F.when(F.col(column).isNull(), 1)
            ).alias(column)
            for column in self.df.columns
        ]).first().asDict()

        self.assertTrue(
            all(count == 0 for count in null_counts.values())
        )

    def test_invalid_date_range(self):
        with self.assertRaises(ValueError):
            build_date_dimension(
                self.spark,
                "2026-12-31",
                "2025-01-01",
            )
    def test_weekend_classification(self):
        saturday = (
            self.df
            .filter("full_date = DATE '2025-01-04'")
            .first()
        )

        sunday = (
            self.df
            .filter("full_date = DATE '2025-01-05'")
            .first()
        )

        monday = (
            self.df
            .filter("full_date = DATE '2025-01-06'")
            .first()
        )

        self.assertEqual(saturday.day_of_week, 6)
        self.assertTrue(saturday.is_weekend)

        self.assertEqual(sunday.day_of_week, 7)
        self.assertTrue(sunday.is_weekend)

        self.assertEqual(monday.day_of_week, 1)
        self.assertFalse(monday.is_weekend)

    def test_invalid_date_format(self):
        with self.assertRaises(ValueError):
            build_date_dimension(
                self.spark,
                "01-01-2025",
                "2025-12-31",
            )


if __name__ == "__main__":
    unittest.main()