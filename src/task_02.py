from src.task_01 import orders, cast_orderitems, cast_customers
from pyspark.sql.functions import date_format, lower, col, lit, when

def drop_dupes(_df):
    return _df.dropDuplicates()

def change_date(_df, col_name: str):
    drop_dupes(_df)
    _frame = _df.withColumn(col_name, date_format(col(col_name), 'yyyy-MM-dd'))
    return _frame

def customers_frame():
    customers_df = cast_customers()
    customers = change_date(customers_df, "signup_date")
    customers = customers.withColumn("customer_tier", lower(col("customer_tier")))
    return customers

def orders_frame():
    order_data = orders()
    orders_df = change_date(order_data, "order_date")
    orders_df = orders_df.filter((orders_df.order_id.isNotNull()) & (orders_df.customer_id.isNotNull()))
    
    orders_df = orders_df.withColumn(
        'is_negative_amount',
         when(orders_df.total_amount < 0, lit(True))
         .when(orders_df.total_amount >= 0, lit(False))
        )
    
    return orders_df



