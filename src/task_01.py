from pyspark.sql import SparkSession, functions as func
from pyspark.sql.types import VarcharType, DateType, DoubleType, IntegerType,CharType
import tempfile
global spark 

spark = SparkSession.builder.appName("Ecommerce spark session").getOrCreate()
def cast_customers():    

    customers = spark.read.csv('data/customers.csv', header=True)
    customers = customers.select(
        customers.customer_id,
        customers.signup_date.try_cast(DateType()),
        customers.country,
        customers.customer_tier,
        customers.email.cast(VarcharType(50))
        )
    
    rejected = customers.filter(customers.signup_date.isNull())
    
    rejected.withColumn("Type Error: ", func.lit("Cannot cast to date type")).show(5)
    rejected.write.mode("append").parquet("data/malformed.parquet")
    return customers



def cast_orderitems():
    orderitems = spark.read.csv('data/order_items.csv', header=True)
    
    orderitems = orderitems.select(
        orderitems.item_id,
        orderitems.order_id,
        orderitems.product_id,
        orderitems.quantity.try_cast(IntegerType()),
        orderitems.unit_price.try_cast(DoubleType()),
        orderitems.category
    )
    rej_quant = orderitems.filter(orderitems.quantity.isNull())
    rej_price = orderitems.filter(orderitems.unit_price.isNull())
    if rej_price:
        rejected = rej_price
        rejected.withColumn('Type Error', func.lit('Cannot cast unit price to type double'))
        rejected.write.mode("append").parquet('data/malformed.parquet')
    if rej_quant:
        rejected = rej_quant
        rejected.withColumn('Type Error', func.lit('Cannot cast quantity to type integer'))
        rejected.write.mode("append").parquet('data/malformed.parquet')
    return orderitems


cast_orderitems()

def orders():
    orders_df = spark.read.csv('data/orders.csv', header=True)
    orders_df.show(5)
    orders_df = orders_df.select(
        orders_df.order_id,
        orders_df.customer_id,
        orders_df.order_date.try_cast(DateType()),
        orders_df.status,
        orders_df.total_amount.try_cast(DoubleType()),
        orders_df.discount_pct.try_cast(DoubleType())
    )
    rejected_orders = orders_df.filter((orders_df.order_date.isNull()) & (orders_df.total_amount.isNull()) & (orders_df.discount_pct.isNull()))
    rejected_orders.withColumn('Type error', func.lit('cannot cast missing or malformed data'))
    rejected_orders.write.mode('append').parquet('data/malformed.parquet')
    return orders_df


def returned_orders():
    returns_df = spark.read.csv('data/returns.csv', header=True)
    returns_df = returns_df.select(
        returns_df.return_id,
        returns_df.order_id,
        returns_df.return_date.try_cast(DateType()),
        returns_df.refund_amount.try_cast(DoubleType())
    )
    
    rejected = returns_df.filter((returns_df.return_date.isNull()) & (returns_df.refund_amount.isNull()))
    rejected.withColumn('Type Error', func.lit('cannot cast missing or malformed data'))
    with tempfile.TemporaryDirectory(prefix="malformed", dir="data") as d:
        rejected.write.mode("overwrite").format("parquet").save(d)
    # rejected.write.mode('overwrite').parquet('data/malformed.parquet')
    return returns_df
    

