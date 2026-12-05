import duckdb

from pipeline.bronze.processor import add_metadata_columns, optimize_dataframe
from pipeline.silver.cleaner import clean_review_dataframe
from pipeline.silver.validator import create_validation_views


def test_ac_002_silver_fixture_classifies_invalid_rows_and_deduplicates(
    bronze_edge_case_df,
):
    input_df = add_metadata_columns(
        optimize_dataframe(bronze_edge_case_df.copy()),
        "fixture.tsv",
        "fixture-run",
    )
    con = duckdb.connect(database=":memory:")
    try:
        con.register("t_bronze", input_df)
        create_validation_views(con, "t_bronze")
        invalid = con.execute(
            """
            SELECT review_id, dlq_rejection_reason
            FROM v_silver_invalid
            """
        ).df()
        valid = con.execute("SELECT * FROM v_silver_valid").df()
    finally:
        con.close()

    reason_counts = invalid["dlq_rejection_reason"].value_counts().to_dict()
    assert reason_counts == {
        "INVALID_STAR_RATING": 1,
        "INVALID_HELPFUL_VOTES": 1,
        "MISSING_REVIEW_ID": 1,
        "MISSING_PRODUCT_ID": 1,
        "MISSING_REVIEW_BODY": 1,
    }
    assert set(valid["review_id"]) == {"R_DUP", "R_HTML"}
    assert valid.loc[valid["review_id"] == "R_DUP", "review_body"].iloc[0] == (
        "Newer duplicate review body"
    )

    cleaned = clean_review_dataframe(valid)
    html_review = cleaned.loc[cleaned["review_id"] == "R_HTML"].iloc[0]
    assert html_review["review_headline"] == "great item"
    assert html_review["review_body"] == "works fits perfectly"
