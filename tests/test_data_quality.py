from pyspark.sql import functions as F

from app.data_quality import (
    build_quarantine_record,
    split_valid_quarantine,
    validate_dataframe,
    validate_llm_events,
    validate_record,
)


def make_row(**overrides):
    row = {
        "request_id": "req_001",
        "created_at": "2026-01-01T00:00:00+00:00",
        "prompt_tokens": 10,
        "completion_tokens": 5,
        "total_tokens": 15,
        "latency_ms": 100,
        "status": "success",
        "estimated_cost_usd": 0.0001,
        "mode": "mock",
        "user_id": "user_001",
        "session_id": "session_001",
        "app_name": "app",
        "feature_name": "chat",
        "prompt_category": "support",
        "prompt_id": "prompt_001",
        "prompt_version": "v1",
        "model_name": "deepseek-chat",
        "provider": "deepseek",
        "error_type": "",
        "http_status": 200,
        "region": "us",
        "environment": "dev",
        "date": "2026-01-01",
    }
    row.update(overrides)
    return row


def test_validate_llm_events_passes_valid_row(spark):
    events = spark.createDataFrame([make_row()])
    validated = validate_llm_events(events)
    valid, quarantine = split_valid_quarantine(validated)

    assert valid.count() == 1
    assert quarantine.count() == 0


def test_validate_llm_events_collects_multiple_rule_failures(spark):
    events = spark.createDataFrame([make_row()]).withColumn(
        "request_id",
        F.lit(None).cast("string"),
    ).withColumn(
        "total_tokens",
        F.lit(999),
    ).withColumn(
        "latency_ms",
        F.lit(0),
    ).withColumn(
        "status",
        F.lit("unknown"),
    ).withColumn(
        "estimated_cost_usd",
        F.lit(-1.0),
    ).withColumn(
        "mode",
        F.lit("bad"),
    )
    validated = validate_llm_events(events)
    valid, quarantine = split_valid_quarantine(validated)

    assert valid.count() == 0
    row = quarantine.collect()[0]
    assert "completeness:missing_request_id" in row["_dq_errors"]
    assert "consistency:token_total_mismatch" in row["_dq_errors"]
    assert "validity:non_positive_latency" in row["_dq_errors"]
    assert "validity:invalid_status" in row["_dq_errors"]
    assert "validity:negative_cost" in row["_dq_errors"]
    assert "validity:invalid_mode" in row["_dq_errors"]


def test_generic_spark_adapter_validates_retrieval_fact(spark):
    events = spark.createDataFrame(
        [
            {
                "retrieval_id": "ret_1",
                "created_at": "2026-01-01T00:00:00Z",
                "top_k": 5,
                "returned_count": 2,
                "hit_count": 3,
                "total_latency_ms": 20,
                "status": "success",
                "mode": "live",
            }
        ]
    )

    _, quarantine = split_valid_quarantine(
        validate_dataframe(events, "dwd_ai_retrieval_request_di")
    )

    assert quarantine.collect()[0]["_dq_errors"] == [
        "consistency:hit_count_exceeds_returned_count"
    ]


def test_dict_adapter_handles_compound_contract_rules():
    feedback_errors = validate_record(
        {
            "feedback_id": "fb_1",
            "created_at": "2026-01-01T00:00:00Z",
            "feedback_type": "rating",
            "rating_value": 8,
            "response_latency_ms": 10,
            "mode": "live",
        },
        "dwd_ai_feedback_action_di",
    )
    access_errors = validate_record(
        {
            "audit_event_id": "audit_1",
            "created_at": "2026-01-01T00:00:00Z",
            "ip_address": "a" * 64,
            "action_type": "query",
            "resource_type": "dashboard",
            "data_classification": "internal",
            "access_granted": False,
            "denial_reason": None,
        },
        "dwd_ai_compliance_access_audit_di",
    )

    assert feedback_errors == ["validity:invalid_rating_value"]
    assert access_errors == ["consistency:missing_denial_reason"]


def test_quarantine_builder_hashes_source_and_deduplicates_errors():
    row = build_quarantine_record(
        {"request_id": "req_1"},
        ["validity:invalid_status", "validity:invalid_status"],
        source_system="langfuse",
        source_entity="generation",
        source_id="gen_1",
        source_payload={"input": "sensitive"},
    )

    assert row["_dq_errors"] == ["validity:invalid_status"]
    assert len(row["_source_payload_hash"]) == 64
    assert "input" not in row
