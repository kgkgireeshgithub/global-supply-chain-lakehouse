import unittest
from unittest.mock import patch

from src.orchestration import silver_pipeline_runner as runner


class FakeSpark:

    def __init__(self):
        self.stopped = False

    def stop(self):
        self.stopped = True


class FakeBronzeDataFrame:

    def count(self):
        return 1


class SilverPipelineFailureTests(unittest.TestCase):

    def setUp(self):
        self.spark = FakeSpark()

    def run_pipeline_with_mocks(
        self,
        entities,
        processing_side_effect,
        audit_side_effect=None,
    ):

        if audit_side_effect is None:
            audit_side_effect = lambda **kwargs: None

        with (
            patch.object(
                runner,
                "create_spark_session",
                return_value=self.spark,
            ),
            patch.object(
                runner,
                "create_run_id",
                return_value="test-run-id",
            ),
            patch.object(
                runner,
                "write_entity_audit",
                side_effect=audit_side_effect,
            ),
            patch.object(
                runner,
                "read_bronze_entity",
                return_value=FakeBronzeDataFrame(),
            ),
            patch.object(
                runner,
                "load_parent_reference_data",
                return_value={},
            ),
            patch.object(
                runner,
                "process_incremental_entity",
                side_effect=processing_side_effect,
            ),
            patch.object(
                runner,
                "ENTITY_ORDER",
                entities,
            ),
        ):

            result = runner.run_silver_pipeline("test_batch")

        return result

    @staticmethod
    def successful_processing(spark, entity, batch_id, reference_data):

        return {
            "entity": entity,
            "input": 10,
            "inserted": 5,
            "updated": 2,
            "skipped": 3,
            "invalid": 0,
            "duplicates": 0,
            "quarantine": 0,
            "reconciliation": "PASS",
        }

    # TEST 1:
    # One independent entity fails.
    # Other independent entities must continue.

    def test_independent_entity_failure_does_not_stop_pipeline(self):

        def processing_side_effect(
            spark,
            entity,
            batch_id,
            reference_data,
        ):

            if entity == "warehouses":
                raise RuntimeError("Simulated warehouse processing failure")

            return self.successful_processing(
                spark,
                entity,
                batch_id,
                reference_data,
            )

        result = self.run_pipeline_with_mocks(
            entities=[
                "customers",
                "warehouses",
                "orders",
            ],
            processing_side_effect=processing_side_effect,
        )

        entity_status = {
            row["entity"]: row["status"]
            for row in result["entities"]
        }

        self.assertEqual(entity_status["customers"], "SUCCESS")
        self.assertEqual(entity_status["warehouses"], "FAILED")
        self.assertEqual(entity_status["orders"], "SUCCESS")

        self.assertEqual(result["failed"], 1)
        self.assertEqual(result["status"], "FAILED")

        self.assertTrue(self.spark.stopped)

    # TEST 2:
    # Parent entity fails.
    # Its dependent entity must become BLOCKED.

    def test_parent_failure_blocks_dependent_entity(self):

        def processing_side_effect(
            spark,
            entity,
            batch_id,
            reference_data,
        ):

            if entity == "suppliers":
                raise RuntimeError("Simulated supplier processing failure")

            return self.successful_processing(
                spark,
                entity,
                batch_id,
                reference_data,
            )

        result = self.run_pipeline_with_mocks(
            entities=[
                "suppliers",
                "products",
            ],
            processing_side_effect=processing_side_effect,
        )

        entity_status = {
            row["entity"]: row["status"]
            for row in result["entities"]
        }

        self.assertEqual(entity_status["suppliers"], "FAILED")
        self.assertEqual(entity_status["products"], "BLOCKED")

        self.assertEqual(result["failed"], 1)
        self.assertEqual(result["blocked"], 1)
        self.assertEqual(result["status"], "FAILED")

        self.assertTrue(self.spark.stopped)

    # TEST 3:
    # Audit writing fails for one entity.
    # Processing and subsequent entities must continue.

    def test_audit_failure_does_not_stop_entity_processing(self):

        def audit_side_effect(**kwargs):

            entity = kwargs["result"]["entity"]

            if entity == "customers":
                raise RuntimeError("Simulated audit storage failure")

        result = self.run_pipeline_with_mocks(
            entities=[
                "customers",
                "suppliers",
            ],
            processing_side_effect=self.successful_processing,
            audit_side_effect=audit_side_effect,
        )

        entity_status = {
            row["entity"]: row["status"]
            for row in result["entities"]
        }

        self.assertEqual(entity_status["customers"], "SUCCESS")
        self.assertEqual(entity_status["suppliers"], "SUCCESS")

        self.assertEqual(result["successful"], 2)
        self.assertEqual(result["audit_failures"], 1)
        self.assertEqual(result["status"], "FAILED")

        self.assertTrue(self.spark.stopped)
        # TEST 4:
    # Bronze read failure for one entity.
    # Other independent entities must continue.

    def test_bronze_read_failure_does_not_stop_pipeline(self):

        def bronze_read_side_effect(spark, entity, batch_id):

            if entity == "customers":
                raise RuntimeError(
                    "Simulated Bronze read failure"
                )

            return FakeBronzeDataFrame()

        with (
            patch.object(
                runner,
                "create_spark_session",
                return_value=self.spark,
            ),
            patch.object(
                runner,
                "create_run_id",
                return_value="test-run-id",
            ),
            patch.object(
                runner,
                "write_entity_audit",
            ),
            patch.object(
                runner,
                "read_bronze_entity",
                side_effect=bronze_read_side_effect,
            ),
            patch.object(
                runner,
                "load_parent_reference_data",
                return_value={},
            ),
            patch.object(
                runner,
                "process_incremental_entity",
                side_effect=self.successful_processing,
            ),
            patch.object(
                runner,
                "ENTITY_ORDER",
                ["customers", "suppliers"],
            ),
        ):

            result = runner.run_silver_pipeline("test_batch")

        entity_status = {
            row["entity"]: row["status"]
            for row in result["entities"]
        }

        self.assertEqual(entity_status["customers"], "FAILED")
        self.assertEqual(entity_status["suppliers"], "SUCCESS")

        self.assertEqual(result["failed"], 1)
        self.assertEqual(result["successful"], 1)
        self.assertEqual(result["status"], "FAILED")

        self.assertTrue(self.spark.stopped)

    # TEST 5:
    # Parent reference loading fails.
    # Dependent entity must become BLOCKED.

    def test_parent_reference_loading_failure_blocks_entity(self):

        def reference_loading_side_effect(spark, entity):

            if entity == "products":
                raise RuntimeError(
                    "Simulated parent reference loading failure"
                )

            return {}

        '''
        result = self.run_pipeline_with_mocks(
            entities=[
                "suppliers",
                "products",
            ],
            processing_side_effect=self.successful_processing,
        )
        '''

        with (
            patch.object(
                runner,
                "create_spark_session",
                return_value=self.spark,
            ),
            patch.object(
                runner,
                "create_run_id",
                return_value="test-run-id",
            ),
            patch.object(
                runner,
                "write_entity_audit",
            ),
            patch.object(
                runner,
                "read_bronze_entity",
                return_value=FakeBronzeDataFrame(),
            ),
            patch.object(
                runner,
                "load_parent_reference_data",
                side_effect=reference_loading_side_effect,
            ),
            patch.object(
                runner,
                "process_incremental_entity",
                side_effect=self.successful_processing,
            ),
            patch.object(
                runner,
                "ENTITY_ORDER",
                ["suppliers", "products"],
            ),
        ):

            result = runner.run_silver_pipeline("test_batch")

        entity_status = {
            row["entity"]: row["status"]
            for row in result["entities"]
        }

        self.assertEqual(entity_status["suppliers"], "SUCCESS")
        self.assertEqual(entity_status["products"], "BLOCKED")

        self.assertEqual(result["successful"], 1)
        self.assertEqual(result["blocked"], 1)
        self.assertEqual(result["status"], "FAILED")

        self.assertTrue(self.spark.stopped)
    @patch(
        "src.orchestration.silver_pipeline_runner.read_bronze_entity"
    )
    @patch(
        "src.orchestration.silver_pipeline_runner.execute_with_retry"
    )
    def test_bronze_read_uses_retry_handler(
        self,
        mock_retry,
        mock_read,
    ):

        from src.orchestration.silver_pipeline_runner import (
            read_bronze_batch_with_retry,
        )

        fake_df = FakeBronzeDataFrame()

        mock_read.return_value = fake_df
        mock_retry.return_value = (fake_df, 10)

        result_df, input_count = read_bronze_batch_with_retry(
            self.spark,
            "customers",
            "test_batch",
        )

        self.assertIs(result_df, fake_df)
        self.assertEqual(input_count, 10)

        mock_retry.assert_called_once()

        retry_arguments = mock_retry.call_args.kwargs

        self.assertEqual(retry_arguments["max_attempts"], 3)
        self.assertEqual(retry_arguments["initial_delay"], 2.0)
        self.assertEqual(retry_arguments["backoff_multiplier"], 2.0)
        self.assertEqual(retry_arguments["jitter_ratio"], 0.2)

        # TEST 6:
    # First Bronze read attempt fails with a transient error.
    # Second attempt succeeds.
    # Actual retry handler must execute the retry.

    @patch("src.orchestration.retry_handler.time.sleep")
    @patch(
        "src.orchestration.retry_handler.random.uniform",
        return_value=1.0,
    )
    @patch(
        "src.orchestration.silver_pipeline_runner.read_bronze_entity"
    )
    def test_bronze_read_retries_after_transient_failure(
        self,
        mock_read,
        mock_random,
        mock_sleep,
    ):

        from src.orchestration.silver_pipeline_runner import (
            read_bronze_batch_with_retry,
        )

        fake_df = FakeBronzeDataFrame()

        mock_read.side_effect = [
            TimeoutError("Temporary Bronze read failure"),
            fake_df,
        ]

        result_df, input_count = read_bronze_batch_with_retry(
            self.spark,
            "customers",
            "test_batch",
        )

        # Verify successful result.
        self.assertIs(result_df, fake_df)
        self.assertEqual(input_count, 1)

        # Verify first attempt failed and second attempt succeeded.
        self.assertEqual(mock_read.call_count, 2)

        # Verify retry delay.
        mock_sleep.assert_called_once_with(2.0)

        # Verify jitter calculation.
        mock_random.assert_called_once_with(0.8, 1.2)


    def test_spark_session_stops_when_run_id_creation_fails(self):

        with (
            patch.object(
                runner,
                "create_spark_session",
                return_value=self.spark,
            ),
            patch.object(
                runner,
                "create_run_id",
                side_effect=RuntimeError("Simulated run ID failure"),
            ),
        ):

            with self.assertRaisesRegex(
                RuntimeError,
                "Simulated run ID failure",
            ):
                runner.run_silver_pipeline("test_batch")

        self.assertTrue(self.spark.stopped)


if __name__ == "__main__":
    unittest.main(verbosity=2)
