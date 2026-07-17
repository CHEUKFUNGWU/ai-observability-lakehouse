"""Shared metric policy for LLM-request DWS grains.

Spark executes these definitions directly. Flink SQL assets are checked against the
rendered select lists so engine limitations stay explicit without duplicating the
metric policy in every job.
"""

from __future__ import annotations

from dataclasses import dataclass
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class LlmRequestDwsDefinition:
    table_name: str
    grain_columns: tuple[str, ...]
    period: str = "1d"
    legacy_feature_names: bool = False

    @property
    def output_names(self) -> dict[str, str]:
        if self.legacy_feature_names:
            return {
                "request": "request_count",
                "success": "success_count",
                "error": "error_count",
                "prompt_tokens": "prompt_tokens",
                "completion_tokens": "completion_tokens",
                "total_tokens": "total_tokens",
                "cost": "estimated_cost_usd",
            }
        return {
            "request": f"request_cnt_{self.period}",
            "success": f"success_cnt_{self.period}",
            "error": f"error_cnt_{self.period}",
            "prompt_tokens": f"prompt_token_cnt_{self.period}",
            "completion_tokens": f"completion_token_cnt_{self.period}",
            "total_tokens": f"total_token_cnt_{self.period}",
            "cost": f"estimated_cost_amt_{self.period}",
        }


LLM_REQUEST_DWS_DEFINITIONS: dict[str, LlmRequestDwsDefinition] = {
    definition.table_name: definition
    for definition in (
        LlmRequestDwsDefinition(
            "dws_ai_llm_feature_request_1d",
            ("date", "app_name", "feature_name", "model_name"),
            legacy_feature_names=True,
        ),
        LlmRequestDwsDefinition(
            "dws_ai_llm_feature_env_request_1d",
            ("date", "app_name", "feature_name", "model_name", "environment"),
        ),
        LlmRequestDwsDefinition(
            "dws_ai_llm_region_request_1d",
            ("date", "region", "environment", "app_name", "model_name"),
        ),
    )
}


def llm_request_dws_definition(table_name: str) -> LlmRequestDwsDefinition:
    try:
        return LLM_REQUEST_DWS_DEFINITIONS[table_name]
    except KeyError as error:
        raise ValueError(f"unsupported LLM request DWS table: {table_name}") from error


def build_llm_request_dws_metrics(events: DataFrame, table_name: str) -> DataFrame:
    """Aggregate one configured grain using the canonical Spark metric policy."""
    definition = llm_request_dws_definition(table_name)
    names = definition.output_names
    aggregations: tuple[Column, ...] = (
        F.count("*").alias(names["request"]),
        F.sum(F.when(F.col("status") == "success", 1).otherwise(0)).alias(names["success"]),
        F.sum(F.when(F.col("status") == "error", 1).otherwise(0)).alias(names["error"]),
        F.sum("prompt_tokens").alias(names["prompt_tokens"]),
        F.sum("completion_tokens").alias(names["completion_tokens"]),
        F.sum("total_tokens").alias(names["total_tokens"]),
        F.sum("estimated_cost_usd").alias(names["cost"]),
        F.round(F.avg("latency_ms"), 2).alias("avg_latency_ms"),
        F.max("latency_ms").alias("max_latency_ms"),
        F.expr("percentile_approx(latency_ms, 0.95)").alias("p95_latency_ms"),
    )
    return events.groupBy(*definition.grain_columns).agg(*aggregations)


def render_flink_llm_request_aggregates(table_name: str, indent: str = "    ") -> str:
    """Render raw-event Flink aggregates with the accepted percentile fallback.

    ADR 004 forbids presenting MAX as p95. Until a streaming percentile aggregate
    is available, Flink emits zero for p95 and keeps MAX in its own column.
    """
    definition = llm_request_dws_definition(table_name)
    names = definition.output_names
    expressions = (
        f"COUNT(*) AS {names['request']}",
        f"SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END) AS {names['success']}",
        f"SUM(CASE WHEN status = 'error' THEN 1 ELSE 0 END) AS {names['error']}",
        f"SUM(prompt_tokens) AS {names['prompt_tokens']}",
        f"SUM(completion_tokens) AS {names['completion_tokens']}",
        f"SUM(total_tokens) AS {names['total_tokens']}",
        f"SUM(estimated_cost_usd) AS {names['cost']}",
        "AVG(latency_ms) AS avg_latency_ms",
        "CAST(MAX(latency_ms) AS BIGINT) AS max_latency_ms",
        "CAST(0 AS BIGINT) AS p95_latency_ms",
    )
    return ",\n".join(f"{indent}{expression}" for expression in expressions)
