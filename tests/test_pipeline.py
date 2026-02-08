from spark_etl.spark import build_spark
from spark_etl.pipeline import PipelineConfig, run


def test_pipeline_runs(tmp_path):
    spark = build_spark("test_spark_etl")
    try:
        raw_path = "data/raw/events.csv"
        curated_path = str(tmp_path / "curated")
        cfg = PipelineConfig(raw_path=raw_path, curated_path=curated_path)
        result = run(spark, cfg)
        assert result["rows"] > 0
        assert all(c["passed"] for c in result["checks"])
    finally:
        spark.stop()
