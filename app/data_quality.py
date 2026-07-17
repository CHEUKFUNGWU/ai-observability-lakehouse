"""Shared DQ and quarantine policy with Spark, Flink, and dict adapters."""

from __future__ import annotations

import ast
import re
from typing import Any, Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from app.llm_event import text_sha256
from app.warehouse_contract import (
    AGENT_ORCHESTRATION_VALIDATION_RULES,
    COMPLIANCE_ACCESS_AUDIT_VALIDATION_RULES,
    COMPLIANCE_DATA_RETENTION_VALIDATION_RULES,
    EVALUATION_JUDGMENT_VALIDATION_RULES,
    FEEDBACK_ACTION_VALIDATION_RULES,
    GUARDRAIL_CHECK_VALIDATION_RULES,
    LLM_REQUEST_VALIDATION_RULES,
    RETRIEVAL_REQUEST_VALIDATION_RULES,
    ValidationRule,
)


VALIDATION_RULES_BY_TABLE: dict[str, tuple[ValidationRule, ...]] = {
    "dwd_ai_llm_request_di": LLM_REQUEST_VALIDATION_RULES,
    "dwd_ai_retrieval_request_di": RETRIEVAL_REQUEST_VALIDATION_RULES,
    "dwd_ai_feedback_action_di": FEEDBACK_ACTION_VALIDATION_RULES,
    "dwd_ai_guardrail_check_di": GUARDRAIL_CHECK_VALIDATION_RULES,
    "dwd_ai_evaluation_judgment_di": EVALUATION_JUDGMENT_VALIDATION_RULES,
    "dwd_ai_compliance_access_audit_di": COMPLIANCE_ACCESS_AUDIT_VALIDATION_RULES,
    "dwd_ai_compliance_data_retention_di": COMPLIANCE_DATA_RETENTION_VALIDATION_RULES,
    "dwd_ai_agent_orchestration_di": AGENT_ORCHESTRATION_VALIDATION_RULES,
}

# Compatibility for existing callers; new code should select rules by table.
VALIDATION_RULES = [
    (rule.expression, rule.category, rule.code)
    for rule in VALIDATION_RULES_BY_TABLE["dwd_ai_llm_request_di"]
]


def validation_rules(table_name: str) -> tuple[ValidationRule, ...]:
    try:
        return VALIDATION_RULES_BY_TABLE[table_name]
    except KeyError as error:
        raise ValueError(f"unsupported DQ table: {table_name}") from error


def validate_dataframe(df: DataFrame, table_name: str) -> DataFrame:
    """Spark adapter: attach status and all failed rule codes to each row."""
    error_columns = [
        F.when(~F.coalesce(F.expr(rule.expression), F.lit(False)), F.lit(rule.error)).otherwise(
            F.lit(None)
        )
        for rule in validation_rules(table_name)
    ]
    dq_errors = F.expr("filter(_dq_error_candidates, candidate -> candidate is not null)")
    return (
        df.withColumn("_dq_error_candidates", F.array(*error_columns))
        .withColumn("_dq_errors", dq_errors)
        .drop("_dq_error_candidates")
        .withColumn(
            "_dq_status",
            F.when(F.size(F.col("_dq_errors")) == 0, F.lit("valid")).otherwise(
                F.lit("quarantine")
            ),
        )
    )


def validate_llm_events(df: DataFrame) -> DataFrame:
    """Compatibility adapter for the original LLM-only interface."""
    return validate_dataframe(df, "dwd_ai_llm_request_di")


def split_valid_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid = df.filter(F.col("_dq_status") == "valid").drop("_dq_status", "_dq_errors")
    quarantine = df.filter(F.col("_dq_status") == "quarantine")
    return valid, quarantine


def render_flink_where_clause(table_name: str, indent: str = "  ") -> str:
    """Flink adapter: render the canonical rules as one WHERE clause."""
    rules = validation_rules(table_name)
    lines = [f"WHERE {rules[0].expression}"]
    lines.extend(f"{indent}AND {rule.expression}" for rule in rules[1:])
    return "\n".join(lines)


def validate_record(record: dict[str, Any], table_name: str) -> list[str]:
    """Dict adapter: return the same category:code errors as Spark."""
    return [rule.error for rule in validation_rules(table_name) if not _evaluate(record, rule.expression)]


def build_quarantine_record(
    normalized: dict[str, Any],
    errors: Iterable[str],
    *,
    source_system: str,
    source_entity: str,
    source_id: str,
    source_payload: Any,
    evidence: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build consistent, hash-backed quarantine evidence without raw payloads."""
    result = {
        **normalized,
        "_dq_status": "quarantine",
        "_dq_errors": list(dict.fromkeys(errors)),
        "_source_system": source_system,
        "_source_entity": source_entity,
        "_source_id": source_id,
        "_source_payload_hash": text_sha256(_canonical_payload(source_payload)),
    }
    if evidence:
        result.update(evidence)
    return result


def _evaluate(record: dict[str, Any], expression: str) -> bool:
    expression = _strip_outer_parentheses(expression.strip())
    parts = _split_top_level(expression, " OR ")
    if len(parts) > 1:
        return any(_evaluate(record, part) for part in parts)
    match = re.fullmatch(r"(\w+) IS (NOT )?NULL", expression)
    if match:
        is_null = record.get(match.group(1)) is None
        return not is_null if match.group(2) else is_null
    match = re.fullmatch(r"CHAR_LENGTH\((\w+)\) = (\d+)", expression)
    if match:
        value = record.get(match.group(1))
        return value is not None and len(str(value)) == int(match.group(2))
    match = re.fullmatch(r"(\w+) IN (\(.+\))", expression)
    if match:
        return record.get(match.group(1)) in ast.literal_eval(match.group(2))
    match = re.fullmatch(r"(\w+) BETWEEN (-?[\d.]+) AND (-?[\d.]+)", expression)
    if match:
        value = record.get(match.group(1))
        return value is not None and float(match.group(2)) <= value <= float(match.group(3))
    parts = _split_top_level(expression, " AND ")
    if len(parts) > 1:
        return all(_evaluate(record, part) for part in parts)
    if re.fullmatch(r"\w+", expression):
        return bool(record.get(expression))
    match = re.fullmatch(r"(\w+) (<=|>=|<>|=|<|>) (.+)", expression)
    if not match:
        raise ValueError(f"unsupported DQ expression for dict adapter: {expression}")
    left = record.get(match.group(1))
    right = _operand(record, match.group(3))
    if left is None or right is None:
        return False
    return {
        "<=": lambda: left <= right,
        ">=": lambda: left >= right,
        "<>": lambda: left != right,
        "=": lambda: left == right,
        "<": lambda: left < right,
        ">": lambda: left > right,
    }[match.group(2)]()


def _operand(record: dict[str, Any], value: str) -> Any:
    addition = _split_top_level(value, " + ")
    if len(addition) > 1:
        operands = [_operand(record, item) for item in addition]
        return None if any(item is None for item in operands) else sum(operands)
    if value in record:
        return record[value]
    if value == "TRUE":
        return True
    if value == "FALSE":
        return False
    try:
        return ast.literal_eval(value)
    except (ValueError, SyntaxError):
        return value


def _strip_outer_parentheses(value: str) -> str:
    while _outer_parentheses_wrap(value):
        value = value[1:-1].strip()
    return value


def _split_top_level(value: str, delimiter: str) -> list[str]:
    depth = 0
    quote = False
    start = 0
    parts: list[str] = []
    index = 0
    while index < len(value):
        char = value[index]
        if char == "'":
            quote = not quote
        elif not quote:
            if char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
            elif depth == 0 and value.startswith(delimiter, index):
                parts.append(value[start:index].strip())
                index += len(delimiter)
                start = index
                continue
        index += 1
    parts.append(value[start:].strip())
    return parts


def _outer_parentheses_wrap(value: str) -> bool:
    if not (value.startswith("(") and value.endswith(")")):
        return False
    depth = 0
    quote = False
    for index, char in enumerate(value):
        if char == "'":
            quote = not quote
            continue
        if quote:
            continue
        depth += 1 if char == "(" else -1 if char == ")" else 0
        if depth == 0 and index < len(value) - 1:
            return False
    return depth == 0


def _canonical_payload(payload: Any) -> str:
    import json

    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
