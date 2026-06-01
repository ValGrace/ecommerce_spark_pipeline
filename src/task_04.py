from pyspark.sql.window import Window 
from pyspark.sql.functions import sum, col, rank, desc, lit, window, count, when, month, year, filter
from src.task_03 import join_tables
from src.task_01 import cast_orderitems
import tempfile


def lifetime_spend():

 customer_orders = join_tables()
#  ranked_spend = customer_orders.groupBy(col("customer_id"))
 win = Window.orderBy(desc(("sum(net_amount)"))).partitionBy("country")
 
 grouped_orders = customer_orders.groupBy("customer_id").agg({"net_amount": "sum"}).alias("net_spend").sort("customer_id")
 orders = customer_orders.select(
    customer_orders.customer_id,
    customer_orders.country,
    customer_orders.email,
  
 )
 orders = orders.join(grouped_orders, "customer_id", "left")
 orders = orders.dropDuplicates()

 orders = orders.withColumn("rank", rank().over(win))
 orders.show()
 with tempfile.TemporaryDirectory(prefix="rich_orders", dir="data") as rich_orders:
    orders.write.mode("overwrite").format("csv").save("data/rich_orders")
 
 return orders
lifetime_spend()


def rolling_order():
    orders = join_tables()
    rolling_window = orders.groupBy("customer_id", window('order_date', '7 days')).agg(count("order_id")).sort("customer_id")
    rolling_window.show(60)
    # with tempfile.TemporaryDirectory(prefix="rolling_orders", dir="data") as rolling_orders:
    #    rolling_window.write.mode("overwrite").format("csv").save("rolling_orders")
    return rolling_window

rolling_order()

def revenue_share():
   order_items = cast_orderitems()
   orders = join_tables()
   mixed_orders = order_items.join(orders, "order_id")
   mixed_orders.show()
   rev_share = mixed_orders.groupBy("category", month('order_date').alias('month'), year('order_date').alias('year')).agg(sum(mixed_orders.net_amount).alias("net_revenue")).sort("category")

   win = Window.orderBy((desc("month"))).partitionBy("year")
   monthly_revenue = sum("net_revenue").over(win)
   rev_share = rev_share.withColumn(
      'revenue_share',
      (col("net_revenue") / monthly_revenue) * 100
   )
   rev_share.show(60)
   rev_share.explain(mode="formatted")
   with tempfile.TemporaryDirectory(prefix="rev_share", dir="data") as rev:
      rev_share.write.mode("overwrite").format("csv").save("data/rev_share")
   return mixed_orders

revenue_share()