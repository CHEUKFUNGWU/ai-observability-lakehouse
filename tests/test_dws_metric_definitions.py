import pytest

from app.dws_metric_definitions import (
    LLM_REQUEST_DWS_DEFINITIONS,
    llm_request_dws_definition,
    render_flink_llm_request_aggregates,
)


def test_llm_request_dws_definitions_own_all_reused_daily_grains():
    assert set(LLM_REQUEST_DWS_DEFINITIONS) == {
        "dws_ai_llm_feature_request_1d",
        "dws_ai_llm_feature_env_request_1d",
        "dws_ai_llm_region_request_1d",
    }
    assert llm_request_dws_definition(
        "dws_ai_llm_region_request_1d"
    ).grain_columns == ("date", "region", "environment", "app_name", "model_name")


def test_flink_adapter_keeps_max_and_percentile_semantics_separate():
    rendered = render_flink_llm_request_aggregates(
        "dws_ai_llm_feature_env_request_1d"
    )

    assert "CAST(MAX(latency_ms) AS BIGINT) AS max_latency_ms" in rendered
    assert "CAST(0 AS BIGINT) AS p95_latency_ms" in rendered
    assert "CAST(MAX(latency_ms) AS BIGINT) AS p95_latency_ms" not in rendered


def test_unknown_llm_request_dws_definition_is_rejected():
    with pytest.raises(ValueError, match="unsupported LLM request DWS table"):
        llm_request_dws_definition("dws_ai_llm_unknown_request_1d")
