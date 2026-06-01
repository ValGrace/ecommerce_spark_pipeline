import pytest 
# from srcfolder.task_03 import 
from ecom_spark_project.src.task_02 import drop_dupes, change_date, customers_frame
from pyspark.sql import SparkSession
from pyspark.testing.utils import assertDataFrameEqual


@pytest.fixture(scope="session")


def spark_fixture():
    spark = SparkSession.builder.appName("Testing PySpark Transformations").getOrCreate()
    yield spark
    spark.stop()

def test_drop_duplicates(spark_fixture):
    sample_dupe_data = [{
        "order_id":1, "quantity":30},
        {"order_id":2, "quantity": 4},
        {"order_id":1, "quantity":30},
        {"order_id":2, "quantity": 7
    }] 
    original_frame = spark_fixture.createDataFrame(sample_dupe_data)
    result = drop_dupes(original_frame)

    expected_data = [{
        "order_id":1, "quantity":30},
        {"order_id":2, "quantity": 4},
        {"order_id":2, "quantity": 7
    }] 

    expected_frame = spark_fixture.createDataFrame(expected_data)
    assert result.subtract(expected_frame).count() == 0
    assert expected_frame.subtract(result).count() == 0

def test_date_change(spark_fixture):
    sample_customer_data = [
        {"customer_id":1, "signup_date":"2022-12-09"},
        {"customer_id":1, "signup_date":"2022-12-09"},
        {"customer_id":2, "signup_date":"2024-02-17"},
        {"customer_id":3, "signup_date":"2023-03-11"}
    ]
    original = spark_fixture.createDataFrame(sample_customer_data)
    test_case = change_date(original, "signup_date")

    expected_data = [
        {"customer_id":1, "signup_date":"2022-12-09"},
        {"customer_id":2, "signup_date":"2024-02-17"},
        {"customer_id":3, "signup_date":"2023-03-11"
    }] 

    expected_frame = spark_fixture.createDataFrame(expected_data)
    assert expected_frame.subtract(test_case).count() == 0
    assert test_case.subtract(expected_frame).count() == 0

