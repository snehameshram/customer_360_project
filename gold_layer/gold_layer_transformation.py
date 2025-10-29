from pyspark.sql import SparkSession
import argparse
from datetime import datetime
from pyspark.sql.functions import to_date, col, count, dayofmonth, month, year
from pyspark.sql.window import Window

if __name__ == '__main__':

    spark = SparkSession.builder.master('local[*]').appName("cust_360").getOrCreate()
    print(spark)

    parser = argparse.ArgumentParser()
    parser.add_argument("--adhoc_date", help="please provide adhoc date.")
    args = parser.parse_args()
    print(f"adhoc date value : {args.adhoc_date}")

    # Scenario 2: if user don't provide date parameter value then, should run for current date.
    # then the logic is

    if not args.adhoc_date:
        adhoc_date = datetime.now().strftime('%Y%m%d')
    else:
        adhoc_date = args.adhoc_date
    print(f'adhoc_date value: {adhoc_date}')


    # Task 1: so here first we read silver layer data which is we stored in parquest format

    customer_profile_location = 'give path'
    customer_transaction_location = 'give path'

    # make df on both dataset
    cust_profile_df = spark.read.parquet('customer_profile_location')
    cust_tran_df = spark.read.parquet(customer_transaction_location)

    cust_profile_df.printSchema()
    cust_tran_df.printSchema()

    # Now apply BI requirements
    # Task 2
    # a) Total Spending Per Customer: Aggregates transaction amounts by customer.
    # so for this calculation we need to join both dataset
    total_spend_per_cust = cust_tran_df.join(cust_profile_df, 'customer_id', 'left')

    total_spend_per_cust.groupBy('customer_id').agg(sum('amount').alias('total_amount_spend')).show(5,False)

    # if i want full info then use window fun

    window_spec = Window.partitionBy('customer_id')

    total_spend_per_cust.withColumn('total_amount_spend', sum('amount').over(window_spec)).show(5,False)

    # b) Top Categories by Spending: Identifies the most popular categories based on spending.

    # c) Customer Profile with Spending: Merges profile and transaction data to summarize customer spending.




    # print("this is changes from main code now you want to correct it and merge it")
    #
    # print("this is second change from date 20251029 ")
    # print('again')

    print("this work is done from branch my-new-requirement")


