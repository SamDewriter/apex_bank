import time
import uuid
from contextlib import contextmanager
from datetime import datetime

from config.config import DQ_METRICS_PATH


@contextmanager
def track_pipeline_run(spark, pipeline_name):
    run_id = str(uuid.uuid4())
    started_at = datetime.utcnow()
    start_time = time.time()
    status = "SUCCESS"

    try:
        yield run_id
    except Exception:
        status = "FAILED"
        raise
    finally:
        duration_seconds = time.time() - start_time
        metrics_df = spark.createDataFrame(
            [(run_id, pipeline_name, started_at, datetime.utcnow(), duration_seconds, status)],
            schema=["run_id", "pipeline_name", "started_at", "finished_at", "duration_seconds", "status"],
        )
        (
            metrics_df.write
                .mode("append")
                .format("delta")
                .save(DQ_METRICS_PATH)
        )
        print(f"[{pipeline_name}] run_id={run_id} status={status} duration={duration_seconds:.1f}s")
