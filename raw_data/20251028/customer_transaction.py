from Scripts.rst2odt import output
from pyspark.sql import SparkSession
import argparse
from datetime import datetime
from pyspark.sql.functions import to_date, col, count, dayofmonth, month, year, when, regexp_replace

if __name__ == '__main__':

    spark = SparkSession.builder.master('local[*]').appName("cust_360").getOrCreate()
    # print(spark)

    parser = argparse.ArgumentParser()
    parser.add_argument("--adhoc_date", help="please provide adhoc date.")
    args = parser.parse_args()
    print(f"adhoc date value : {args.adhoc_date}")

    if not args.adhoc_date:
        adhoc_date = datetime.now().strftime('%Y%m%d')
    else:
        adhoc_date = args.adhoc_date
    print(f'adhoc_date value: {adhoc_date}')

    input_location = f"E:\\DERecording\\Spark\\SparkRecording\\cust_360\\raw_data\\{adhoc_date}\\customer_transcation.csv"
    transaction_df = spark.read.csv(input_location, header=True, inferSchema=True)
    # transaction_df.show(10,False)
    transaction_df.printSchema()

    # Task 1: convert transaction date to to_date
    transaction_df = transaction_df.withColumn('transaction_dt', to_date(col('transaction_date'), 'yyyy-MM-dd'))
    # transaction_df.show(5, False)
    # transaction_df.printSchema()
    # print(transaction_df.count()) # 100000

    # Task 2: Remove Duplicates, so here remove duplicates on specific date and after comparing the date delete transaction_dt column
    transaction_df = transaction_df.dropDuplicates(['transaction_id','customer_id','transaction_dt']).drop('transaction_dt')

    print(transaction_df.count()) #100000
    transaction_df.printSchema()

    # Task 3: generate is_large_transaction where transaction is > $1000

    transaction_df = transaction_df.withColumn('is_large_transaction', when(col('amount') > 1000, True).otherwise(False))

    # print(
    #     transaction_df.select('amount', 'is_large_transaction').distinct().show()
    # )

    # Task 4: Remove special characters from category column
    transaction_df = transaction_df.withColumn('category', regexp_replace('category', '[^A-Za-z0-9]', ''))

    # print(
    #     transaction_df.select(col('category')).show(10,False)
    # )

    # Task 4: amount validation (e.g., values exceeding $1M or less than 0 are discarded).

    transaction_df = transaction_df.filter(col('amount')< 1000000 & col('amount') > 0)
    print(
        transaction_df.select('amount').distinct().show()
    )

    


    # write data to silver layer

    # output_location = f"E:\\DERecording\\Spark\\SparkRecording\\cust_360\\silver_layer\\{adhoc_date}\\customer_transcation"
    #
    # transaction_df.write.mode('overwrite').parquet(output_location)