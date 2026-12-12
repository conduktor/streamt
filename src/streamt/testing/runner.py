"""Test runner for streamt tests."""

from __future__ import annotations

import json
import logging
import math
import time
import uuid
from dataclasses import dataclass
from typing import TypedDict

from pydantic import BaseModel, ValidationError

from streamt.core.models import (
    AcceptedTypesAssertion,
    AcceptedValuesAssertion,
    CustomSqlAssertion,
    DataTest,
    DataTestType,
    DistributionAssertion,
    ForeignKeyAssertion,
    MaxLagAssertion,
    NotNullAssertion,
    RangeAssertion,
    StreamtProject,
    ThroughputAssertion,
    UniqueKeyAssertion,
)

logger = logging.getLogger(__name__)

JsonRecord = dict[str, object]


class AssertionResult(TypedDict, total=False):
    """Structured result returned by a sample assertion."""

    passed: bool
    errors: list[str]
    warnings: list[str]


@dataclass(frozen=True)
class _ParsedAssertion:
    """A shape-checked assertion and its validated configuration."""

    assertion_type: str
    config: BaseModel | dict[str, object]


_ASSERTION_CONFIG_MODELS: dict[str, type[BaseModel]] = {
    "not_null": NotNullAssertion,
    "unique_key": UniqueKeyAssertion,
    "accepted_values": AcceptedValuesAssertion,
    "accepted_types": AcceptedTypesAssertion,
    "range": RangeAssertion,
    "max_lag": MaxLagAssertion,
    "throughput": ThroughputAssertion,
    "distribution": DistributionAssertion,
    "foreign_key": ForeignKeyAssertion,
    "custom_sql": CustomSqlAssertion,
}


def resolve_sample_test_topic(project: StreamtProject, target_name: str) -> str | None:
    """Resolve the exact Kafka topic consumed by a sample test target."""
    model = project.get_model(target_name)
    if model:
        topic_config = model.get_topic_config()
        if topic_config and topic_config.name:
            return topic_config.name
        return model.name

    source = project.get_source(target_name)
    if source:
        return source.topic

    return None


def _format_assertion_error(index: int, assertion_type: str, exc: ValidationError) -> str:
    """Format assertion validation failures with stable collection paths."""
    details = []
    for error in exc.errors():
        location = " → ".join(str(part) for part in error["loc"])
        path = f"assertions → {index} → {assertion_type}"
        if location:
            path = f"{path} → {location}"
        details.append(f"field '{path}': {error['msg']}")
    return "; ".join(details)


def _parse_assertions(assertions: object) -> tuple[list[_ParsedAssertion], list[str]]:
    """Validate assertion container/config shapes without trusting model construction."""
    if not isinstance(assertions, list):
        return [], ["field 'assertions' must be a list"]

    parsed: list[_ParsedAssertion] = []
    errors: list[str] = []
    for index, assertion in enumerate(assertions):
        if not isinstance(assertion, dict) or len(assertion) != 1:
            errors.append(
                f"field 'assertions → {index}' must contain exactly one assertion type"
            )
            continue

        assertion_type, raw_config = next(iter(assertion.items()))
        if not isinstance(assertion_type, str):
            errors.append(f"field 'assertions → {index}' must use a string assertion type")
            continue

        config_model = _ASSERTION_CONFIG_MODELS.get(assertion_type)
        if config_model is not None:
            try:
                config: BaseModel | dict[str, object] = config_model.model_validate(raw_config)
            except ValidationError as exc:
                errors.append(_format_assertion_error(index, assertion_type, exc))
                continue
        elif isinstance(raw_config, dict):
            config = {
                key: value for key, value in raw_config.items() if isinstance(key, str)
            }
            if len(config) != len(raw_config):
                errors.append(
                    f"field 'assertions → {index} → {assertion_type}' "
                    "must use string keys"
                )
                continue
        else:
            errors.append(
                f"field 'assertions → {index} → {assertion_type}' must be a mapping"
            )
            continue

        parsed.append(_ParsedAssertion(assertion_type=assertion_type, config=config))

    return parsed, errors


def _sample_errors(assertions: list[_ParsedAssertion]) -> list[str]:
    """Refuse checks the sample runner cannot actually evaluate before reading Kafka."""
    errors: list[str] = []
    for assertion in assertions:
        config = assertion.config
        if isinstance(config, NotNullAssertion):
            if not config.columns:
                errors.append("not_null requires at least one column")
        elif isinstance(config, AcceptedValuesAssertion):
            if not config.values:
                errors.append("accepted_values requires at least one value")
        elif isinstance(config, RangeAssertion):
            bounds = [bound for bound in (config.min, config.max) if bound is not None]
            if not bounds or not all(math.isfinite(bound) for bound in bounds):
                errors.append("range requires finite bounds and at least one of min or max")
            elif config.min is not None and config.max is not None and config.min > config.max:
                errors.append("range min must not exceed max")
        elif isinstance(config, UniqueKeyAssertion):
            if config.window is not None:
                errors.append("Sample unique_key checks the whole sample and cannot use a window")
            if config.tolerance is not None and not 0 <= config.tolerance <= 1:
                errors.append("unique_key tolerance must be between 0 and 1")
        else:
            errors.append(f"Unsupported sample assertion '{assertion.assertion_type}'")
    return errors


def schema_declaration_errors(raw: object, declared: set[str]) -> tuple[list[str], list[str]]:
    """Check assertion structure and return missing columns without executing a test."""
    assertions, errors = _parse_assertions(raw)
    missing: list[str] = []
    for assertion in assertions:
        config = assertion.config
        if isinstance(config, NotNullAssertion):
            names = config.columns
        elif isinstance(config, AcceptedTypesAssertion):
            names = list(config.types)
        elif isinstance(config, UniqueKeyAssertion):
            names = [config.key]
        elif isinstance(
            config,
            (AcceptedValuesAssertion, RangeAssertion, MaxLagAssertion,
             DistributionAssertion, ForeignKeyAssertion),
        ):
            names = [config.column]
        else:
            continue
        if not names:
            errors.append(f"{assertion.assertion_type} requires at least one column")
        if declared:
            for name in names:
                if name not in declared:
                    missing.append(name)

    return errors, missing


def has_review_assertions(kind: str, assertions: object, sample_size: object) -> bool:
    """Exclude empty checks and samples the runner would reject before reading records."""
    parsed, errors = _parse_assertions(assertions)
    if not parsed or errors:
        return False
    if kind == "sample":
        return not _sample_errors(parsed) and (
            sample_size is None or (isinstance(sample_size, int) and sample_size > 0)
        )
    for assertion in parsed:
        config = assertion.config
        if isinstance(config, NotNullAssertion) and not config.columns:
            continue
        if isinstance(config, AcceptedTypesAssertion) and not config.types:
            continue
        if isinstance(config, AcceptedValuesAssertion) and not config.values:
            continue
        return True
    return False


class TestRunner:
    """Runner for streamt tests.

    Supports three test types:
    - schema: Checks assertion structure and explicitly declared columns offline
    - sample: Consumes N messages from Kafka and validates assertions
    - continuous: Reports status of deployed Flink monitoring jobs
    """

    def __init__(self, project: StreamtProject) -> None:
        """Initialize test runner."""
        self.project = project
        self._consumer = None

    def run(self, tests: list[DataTest]) -> list[dict[str, object]]:
        """Run a list of tests."""
        results: list[dict[str, object]] = []

        for test in tests:
            if test.type == DataTestType.SCHEMA:
                result = self._run_schema_test(test)
            elif test.type == DataTestType.SAMPLE:
                result = self._run_sample_test(test)
            elif test.type == DataTestType.CONTINUOUS:
                result = self._run_continuous_test(test)
            else:
                result = {
                    "name": test.name,
                    "status": "skipped",
                    "errors": [f"Unknown test type: {test.type}"],
                }

            results.append(result)

        return results

    def _run_schema_test(self, test: DataTest) -> dict[str, object]:
        """Check local declaration structure without consulting a registry or records."""
        target = self.project.get_model(test.model) or self.project.get_source(test.model)
        if target is None:
            return {
                "name": test.name,
                "status": "failed",
                "errors": [f"Model/source '{test.model}' not found"],
            }

        declared = {column.name for column in target.columns or []}
        errors, missing = schema_declaration_errors(test.assertions, declared)
        errors.extend(f"Column '{name}' is missing from '{test.model}' declarations" for name in missing)
        if errors:
            return {"name": test.name, "status": "failed", "errors": errors}

        return {
            "name": test.name,
            "status": "passed",
            "message": (
                "Checked assertion structure and declared column names only"
                if declared else "Checked assertion structure only (no declared columns)"
            ),
        }

    def _run_sample_test(self, test: DataTest) -> dict[str, object]:
        """Run a sample test by consuming messages from Kafka."""
        errors: list[str] = []
        warnings: list[str] = []

        sample_size = 100 if test.sample_size is None else test.sample_size

        # Get the model/source and determine topic
        topic = self._get_topic_for_test(test.model)
        if not topic:
            return {
                "name": test.name,
                "status": "failed",
                "errors": [f"Cannot determine topic for '{test.model}'"],
            }

        parsed_assertions, assertion_errors = _parse_assertions(test.assertions)
        assertion_errors.extend(_sample_errors(parsed_assertions))
        if not test.assertions:
            assertion_errors.append("Sample tests require at least one assertion")
        if sample_size <= 0:
            assertion_errors.append("sample_size must be positive")
        if assertion_errors:
            return {
                "name": test.name,
                "status": "failed",
                "errors": assertion_errors,
            }

        # Sample messages from Kafka
        try:
            messages = self._sample_messages_from_kafka(topic, sample_size)

            if not messages:
                return {
                    "name": test.name,
                    "status": "failed",
                    "errors": [f"No messages found in topic '{topic}'"],
                    "sample_size": 0,
                }

            if len(messages) < sample_size:
                warnings.append(f"Sample ended after {len(messages)} of {sample_size} requested messages")

            for assertion in parsed_assertions:
                result = self._run_assertion(assertion, messages)

                if not result.get("passed", False):
                    errors.extend(result.get("errors", []))
                warnings.extend(result.get("warnings", []))

        except ImportError:
            return {
                "name": test.name,
                "status": "failed",
                "errors": ["confluent-kafka is not installed. Reinstall streamt."],
            }
        except Exception as e:
            return {
                "name": test.name,
                "status": "failed",
                "errors": [f"Failed to sample messages: {e}"],
            }

        if errors:
            return {
                "name": test.name,
                "status": "failed",
                "errors": errors,
                "warnings": warnings,
                "sample_size": len(messages),
            }

        return {
            "name": test.name,
            "status": "passed",
            "sample_size": len(messages),
            "warnings": warnings if warnings else None,
        }

    def _run_continuous_test(self, test: DataTest) -> dict[str, object]:
        """Check status of a continuous test (deployed as Flink job)."""
        from streamt.deployer.flink import FlinkDeployer

        if not self.project.runtime.flink:
            return {
                "name": test.name,
                "status": "failed",
                "errors": ["Continuous test requires Flink. Configure runtime.flink"],
            }

        # Check if we can query Flink for job status
        flink_config = self.project.runtime.flink
        default_cluster = flink_config.default
        if default_cluster and default_cluster in flink_config.clusters:
            cluster = flink_config.clusters[default_cluster]
            if cluster.rest_url:
                try:
                    with FlinkDeployer(cluster.rest_url) as deployer:
                        job_state = deployer.get_job_state(f"test_{test.name}")

                    if job_state.exists:
                        return {
                            "name": test.name,
                            "status": "passed" if job_state.status == "RUNNING" else "failed",
                            "job_status": job_state.status,
                            "message": f"Continuous test job is {job_state.status}",
                        }
                except ConnectionError as e:
                    return {
                        "name": test.name,
                        "status": "error",
                        "errors": [f"Cannot connect to Flink: {e}"],
                    }
                except Exception as e:
                    logger.warning(f"Failed to check Flink job status for test '{test.name}': {e}")
                    return {
                        "name": test.name,
                        "status": "error",
                        "errors": [f"Flink query failed: {e}"],
                    }

        return {
            "name": test.name,
            "status": "skipped",
            "message": "Continuous test not deployed. Use 'streamt apply' to deploy.",
        }

    def _get_topic_for_test(self, model_name: str) -> str | None:
        """Get the Kafka topic for a model or source."""
        return resolve_sample_test_topic(self.project, model_name)

    def _sample_messages_from_kafka(
        self, topic: str, sample_size: int, timeout_ms: int = 10000
    ) -> list[JsonRecord]:
        """Sample messages from a Kafka topic.

        Args:
            topic: The topic to consume from
            sample_size: Maximum number of messages to consume
            timeout_ms: Consumer timeout in milliseconds

        Returns:
            List of deserialized messages (JSON parsed)
        """
        from confluent_kafka import Consumer, KafkaError

        if sample_size <= 0:
            return []
        if timeout_ms < 0:
            raise ValueError("timeout_ms must be non-negative")

        consumer_config: dict[str, object] = dict(
            self.project.runtime.kafka.to_confluent_config()
        )
        consumer_config.update(
            {
                "group.id": f"streamt-sample-{uuid.uuid4()}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "isolation.level": "read_committed",
                "log_level": 0,
            }
        )
        messages: list[JsonRecord] = []
        consumer = Consumer(consumer_config)
        deadline = time.monotonic() + (timeout_ms / 1000)

        try:
            consumer.subscribe([topic])
            while len(messages) < sample_size:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                msg = consumer.poll(timeout=min(1.0, remaining))
                if msg is None:
                    continue
                message_error = msg.error()
                if message_error is not None:
                    if message_error.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(f"Kafka consumer error: {message_error}")

                raw_value = msg.value()
                if raw_value is None:
                    continue
                value = json.loads(raw_value.decode("utf-8"))
                if not isinstance(value, dict):
                    raise ValueError(
                        f"Expected a JSON object in topic '{topic}', got {type(value).__name__}"
                    )
                messages.append(value)
        finally:
            consumer.close()

        return messages

    def _run_assertion(
        self, assertion: _ParsedAssertion, messages: list[JsonRecord]
    ) -> AssertionResult:
        """Run a single assertion against sampled messages."""
        if assertion.assertion_type == "not_null" and isinstance(
            assertion.config, NotNullAssertion
        ):
            return self._assert_not_null(assertion.config, messages)
        if assertion.assertion_type == "accepted_values" and isinstance(
            assertion.config, AcceptedValuesAssertion
        ):
            return self._assert_accepted_values(assertion.config, messages)
        if assertion.assertion_type == "range" and isinstance(
            assertion.config, RangeAssertion
        ):
            return self._assert_range(assertion.config, messages)
        if assertion.assertion_type == "unique_key" and isinstance(
            assertion.config, UniqueKeyAssertion
        ):
            return self._assert_unique_key(assertion.config, messages)
        return {
            "passed": False,
            "errors": [f"Unsupported sample assertion '{assertion.assertion_type}'"],
        }

    def _assert_not_null(
        self, config: NotNullAssertion, messages: list[JsonRecord]
    ) -> AssertionResult:
        """Assert that specified columns are not null."""
        errors: list[str] = []
        null_counts: dict[str, int] = dict.fromkeys(config.columns, 0)

        for message in messages:
            for column in config.columns:
                if message.get(column) is None:
                    null_counts[column] += 1

        for column, count in null_counts.items():
            if count > 0:
                errors.append(
                    f"Column '{column}' has {count} missing or null values in {len(messages)} messages"
                )

        return {"passed": len(errors) == 0, "errors": errors}

    def _assert_accepted_values(
        self, config: AcceptedValuesAssertion, messages: list[JsonRecord]
    ) -> AssertionResult:
        """Assert that a column only contains accepted values."""
        errors: list[str] = []
        invalid = 0
        for message in messages:
            value = message.get(config.column)
            if config.column not in message or not any(
                isinstance(value, bool) == isinstance(accepted, bool) and value == accepted
                for accepted in config.values
            ):
                invalid += 1
        if invalid:
            errors.append(f"Column '{config.column}' has {invalid} missing or invalid values")

        return {"passed": len(errors) == 0, "errors": errors}

    def _assert_range(
        self, config: RangeAssertion, messages: list[JsonRecord]
    ) -> AssertionResult:
        """Assert that a column's values fall within a range."""
        errors: list[str] = []
        violations: dict[str, int] = {"below_min": 0, "above_max": 0, "invalid": 0}

        for message in messages:
            value = message.get(config.column)
            if (
                isinstance(value, bool) or not isinstance(value, (int, float))
                or (isinstance(value, float) and not math.isfinite(value))
            ):
                violations["invalid"] += 1
                continue
            if config.min is not None and value < config.min:
                violations["below_min"] += 1
            if config.max is not None and value > config.max:
                violations["above_max"] += 1

        if violations["invalid"]:
            errors.append(
                f"Column '{config.column}' has {violations['invalid']} missing or non-numeric values"
            )
        if violations["below_min"] > 0:
            errors.append(
                f"Column '{config.column}' has {violations['below_min']} values "
                f"below min {config.min}"
            )
        if violations["above_max"] > 0:
            errors.append(
                f"Column '{config.column}' has {violations['above_max']} values "
                f"above max {config.max}"
            )

        return {"passed": len(errors) == 0, "errors": errors}

    def _assert_unique_key(
        self, config: UniqueKeyAssertion, messages: list[JsonRecord]
    ) -> AssertionResult:
        """Assert that a key is unique within the sample."""
        tolerance = config.tolerance or 0.0
        errors: list[str] = []
        seen: set[tuple[bool, object]] = set()
        duplicates = 0
        for message in messages:
            value = message.get(config.key)
            if not isinstance(value, (str, int, float, bool)) or (
                isinstance(value, float) and not math.isfinite(value)
            ):
                return {
                    "passed": False,
                    "errors": [f"Key '{config.key}' must be present, non-null and scalar"],
                }
            # Python considers True equal to 1, but they are distinct JSON values.
            key = (isinstance(value, bool), value)
            if key in seen:
                duplicates += 1
            seen.add(key)

        duplicate_rate = duplicates / len(messages) if messages else 0

        if duplicate_rate > tolerance:
            errors.append(
                f"Key '{config.key}' has {duplicate_rate:.2%} duplicate rate "
                f"(tolerance: {tolerance:.2%})"
            )

        return {"passed": len(errors) == 0, "errors": errors}
