
import time
import logging
import random
from typing import Callable, TypeVar

T = TypeVar("T")

logger = logging.getLogger(__name__)


def execute_with_retry(
    operation: Callable[[], T],
    operation_name: str,
    max_attempts: int = 3,
    initial_delay: float = 2.0,
    backoff_multiplier: float = 2.0,
    jitter_ratio: float = 0.2,
    retryable_exceptions: tuple = (TimeoutError, ConnectionError),
) -> T:
    """
    Execute an operation with bounded retries,
    exponential backoff and bounded jitter.

    Example with 20% jitter:

    Attempt 1 fails:
        Base delay = 2 seconds
        Actual delay = 1.6 to 2.4 seconds

    Attempt 2 fails:
        Base delay = 4 seconds
        Actual delay = 3.2 to 4.8 seconds

    Final attempt fails:
        Raise the original exception.
    """

    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")

    if initial_delay < 0:
        raise ValueError("initial_delay cannot be negative")

    if backoff_multiplier < 1:
        raise ValueError("backoff_multiplier must be at least 1")

    if not 0 <= jitter_ratio <= 1:
        raise ValueError("jitter_ratio must be between 0 and 1")

    for attempt in range(1, max_attempts + 1):

        try:
            logger.info(
                "Executing %s - Attempt %s/%s",
                operation_name,
                attempt,
                max_attempts,
            )

            result = operation()

            logger.info(
                "%s completed successfully",
                operation_name,
            )

            return result

        except retryable_exceptions:

            if attempt == max_attempts:
                logger.exception(
                    "%s failed after %s attempts",
                    operation_name,
                    max_attempts,
                )
                raise

            base_delay = (
                initial_delay
                * (backoff_multiplier ** (attempt - 1))
            )

            jitter_factor = random.uniform(
                1 - jitter_ratio,
                1 + jitter_ratio,
            )

            delay = base_delay * jitter_factor

            logger.warning(
                "%s failed on attempt %s. "
                "Base delay: %.2f seconds. "
                "Actual retry delay: %.2f seconds.",
                operation_name,
                attempt,
                base_delay,
                delay,
            )

            time.sleep(delay)

        except Exception:
            logger.exception(
                "%s failed with a non-retryable exception",
                operation_name,
            )
            raise
