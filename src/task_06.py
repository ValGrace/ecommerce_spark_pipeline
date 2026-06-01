from src.task_05 import excess_refunds
from pyspark.sql import functions as sf
import tempfile


def enriched_dataset():
    final_dataset = excess_refunds()
    invalid_orders = final_dataset.filter(
        (sf.col("customer_id").isNull()) | (sf.col("net_amount") < 0)
    )
    invalid_count = invalid_orders.count()
    assert invalid_count > 0, f"Data quality check failed: {invalid_count} invalid orders found"
    
    with tempfile.TemporaryDirectory(prefix="final_dt", dir="data") as final_dt:
        final_dataset.write.mode("overwrite").format("parquet").save("final_dt")
 
