from src.task_04 import revenue_share
from src.task_01 import returned_orders
from src.task_02 import change_date
from pyspark.sql import functions as sf
from pyspark.sql.window import Window
import tempfile

def return_analysis():
    orders = revenue_share()
    returns = returned_orders()
    returns = change_date(returns, "return_date")
    # join the tables using a broadcast join => prevent shuffling
    enriched_orders = orders.join(sf.broadcast(returns), "order_id", "left")
    enriched_orders.explain(extended=False)
    enriched_orders.show()
    total_orders = sf.count("order_id").alias("orders_count")
    # total_orders.show()
    total_returns = sf.count("return_id").alias("returns_count")
    return_rate = sf.try_divide(total_returns, total_orders)
    
    return_rates = enriched_orders.groupBy("category", "customer_tier").agg(return_rate).sort("category")

    return_rates.show()
    return enriched_orders

def top_customers():
    enriched = return_analysis()
    total_refunds = sf.sum("refund_amount").alias("total_refunds")
    top_10_customers = enriched.groupBy("customer_id").agg(total_refunds).sort("customer_id")
    win = Window.orderBy(sf.desc("total_refunds"))
    top_10_customers = top_10_customers.withColumn("row_number", sf.row_number().over(win))
    top_10_customers.show(10)

    with tempfile.TemporaryDirectory(prefix="top_10_customers", dir="data") as top_10:
        top_10_customers.write.mode("overwrite").format("csv").save("data/top_10_customers")

top_customers()

def excess_refunds():
    enriched_ord = return_analysis()
    enriched_ord = enriched_ord.withColumn(
        'refund_exceeds_order',
        sf.when(enriched_ord.refund_amount > enriched_ord.net_amount, sf.lit(True))
        .otherwise(sf.lit(False))
    )
    enriched_ord.show()
    with tempfile.TemporaryDirectory(prefix="enriched_data", dir="data") as enriched:
        enriched_ord.write.mode("overwrite").format("csv").save("data/enriched_orders")
    return enriched_ord

