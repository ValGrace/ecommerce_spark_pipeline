from src.task_02 import drop_dupes, customers_frame, orders_frame
from src.task_01 import cast_orderitems
import tempfile
from pyspark.sql.functions import lit, sum


def join_tables():
    items = cast_orderitems()
    order_items = drop_dupes(items)
    customers = customers_frame()
    orders = orders_frame()
    orders_df = orders.join(customers, 'customer_id')
    anti = order_items.join(orders_df, "order_id", "anti")
    anti.show()
    with tempfile.TemporaryDirectory(prefix="orphaned", dir="data") as orphan:
        anti.write.mode("overwrite").format("parquet").save("data/orphan")
    orders_df = orders_df.withColumn(
        'net_amount',
        lit(orders_df.total_amount * (1 - orders_df.discount_pct/100))
    )
 
    orders_df.show()
  
    return orders_df
join_tables()