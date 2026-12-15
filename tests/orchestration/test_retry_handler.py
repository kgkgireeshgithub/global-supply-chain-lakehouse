
import unittest
from unittest.mock import call, patch

from src.orchestration.retry_handler import execute_with_retry


class RetryHandlerTests(unittest.TestCase):

    # TEST 1: Temporary failures followed by success.

    @patch("src.orchestration.retry_handler.time.sleep")
    @patch("src.orchestration.retry_handler.random.uniform", return_value=1.0)
    def test_retry_then_success(self, mock_random, mock_sleep):

        attempts = {"count": 0}

        def operation():
            attempts["count"] += 1

            if attempts["count"] < 3:
                raise TimeoutError("Temporary timeout")

            return "SUCCESS"

        result = execute_with_retry(
            operation=operation,
            operation_name="test_operation",
            max_attempts=3,
            initial_delay=1,
            backoff_multiplier=2,
        )

        self.assertEqual(result, "SUCCESS")
        self.assertEqual(attempts["count"], 3)
        self.assertEqual(mock_sleep.call_args_list, [
            call(1.0),
            call(2.0),
        ])
        self.assertEqual(mock_random.call_count, 2)

    # TEST 2: Maximum attempts reached.

    @patch("src.orchestration.retry_handler.time.sleep")
    @patch("src.orchestration.retry_handler.random.uniform", return_value=1.0)
    def test_maximum_attempts_exhausted(self, mock_random, mock_sleep):

        attempts = {"count": 0}

        def operation():
            attempts["count"] += 1
            raise TimeoutError("Service unavailable")

        with self.assertRaises(TimeoutError):
            execute_with_retry(
                operation=operation,
                operation_name="test_operation",
                max_attempts=3,
                initial_delay=1,
                backoff_multiplier=2,
            )

        self.assertEqual(attempts["count"], 3)
        self.assertEqual(mock_sleep.call_count, 2)
        self.assertEqual(mock_random.call_count, 2)

    # TEST 3: Non-retryable exception fails immediately.

    @patch("src.orchestration.retry_handler.time.sleep")
    @patch("src.orchestration.retry_handler.random.uniform")
    def test_non_retryable_exception(self, mock_random, mock_sleep):

        attempts = {"count": 0}

        def operation():
            attempts["count"] += 1
            raise ValueError("Invalid input")

        with self.assertRaises(ValueError):
            execute_with_retry(
                operation=operation,
                operation_name="test_operation",
                max_attempts=3,
            )

        self.assertEqual(attempts["count"], 1)
        mock_sleep.assert_not_called()
        mock_random.assert_not_called()

    # TEST 4: Invalid retry configuration.

    def test_invalid_configuration(self):

        invalid_configs = [
            {"max_attempts": 0},
            {"initial_delay": -1},
            {"backoff_multiplier": 0.5},
            {"jitter_ratio": -0.1},
            {"jitter_ratio": 1.1},
        ]

        for config in invalid_configs:
            with self.subTest(config=config):
                with self.assertRaises(ValueError):
                    execute_with_retry(
                        operation=lambda: "SUCCESS",
                        operation_name="test_operation",
                        **config,
                    )

    # TEST 5: Exponential backoff with zero jitter.

    @patch("src.orchestration.retry_handler.time.sleep")
    @patch("src.orchestration.retry_handler.random.uniform", return_value=1.0)
    def test_exponential_backoff(self, mock_random, mock_sleep):

        def operation():
            raise ConnectionError("Connection lost")

        with self.assertRaises(ConnectionError):
            execute_with_retry(
                operation=operation,
                operation_name="test_operation",
                max_attempts=4,
                initial_delay=2,
                backoff_multiplier=2,
            )

        self.assertEqual(mock_sleep.call_args_list, [
            call(2.0),
            call(4.0),
            call(8.0),
        ])

        self.assertEqual(mock_random.call_count, 3)

    # TEST 6: Jitter produces bounded random delays.

    @patch("src.orchestration.retry_handler.time.sleep")
    @patch(
        "src.orchestration.retry_handler.random.uniform",
        side_effect=[0.8, 1.2],
    )
    def test_jitter_delay_range(self, mock_random, mock_sleep):

        def operation():
            raise TimeoutError("Temporary failure")

        with self.assertRaises(TimeoutError):
            execute_with_retry(
                operation=operation,
                operation_name="jitter_test",
                max_attempts=3,
                initial_delay=2,
                backoff_multiplier=2,
                jitter_ratio=0.2,
            )

        self.assertEqual(mock_sleep.call_args_list, [
            call(1.6),
            call(4.8),
        ])

        self.assertEqual(mock_random.call_count, 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
