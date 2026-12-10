from vuelos.common.audit import add_audit_columns


def test_add_audit_columns(spark):
    df = spark.createDataFrame(
        [("AA", "American Airlines")],
        ["code", "name"]
    )

    result = add_audit_columns(
        df,
        source="kaggle",
        batch_id="test-123"
    )

    row = result.first()

    assert row["_source"] == "kaggle"
    assert row["_batch_id"] == "test-123"
    assert row["_ingested_at"] is not None