from pyspark.sql import SparkSession
import argparse
from datetime import datetime
from pyspark.sql.functions import to_date, col, count, dayofmonth, month, year

if __name__ == '__main__':

    spark = SparkSession.builder.master('local[*]').appName("cust_360").getOrCreate()
    # print(spark)

    # store input file in variable
    # here we hardcode the date, but if we want to fetch current_date or user_input date then we argparse
    # so before argparse
    # input_location1 = r"E:\\DERecording\\Spark\\SparkRecording\\cust_360\\raw_data\\20251028\\customer_profile.csv"
    # input_location2 = r"E:\DERecording\Spark\SparkRecording\cust_360\raw_data\20251028\customer_transcation.csv"

    # Initialize argparse

    # Scenario 1: if user provide date, then convert that date into yyyyMMdd format
    # Scenario 2: if user don't provide date parameter value then, should run for current date .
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


    # after argparse
    # input_location1 = f"E:\\DERecording\\Spark\\SparkRecording\\cust_360\\raw_data\\{args.adhoc_date}\\customer_profile.csv"
    # input_location2 = f"E:\\DERecording\\Spark\\SparkRecording\\cust_360\\raw_data\\{args.adhoc_date}\\customer_transcation.csv"

    # then after current date argparse we need to define adhoc_date instead args.adhoc_date

    input_location1 = f"E:\\DERecording\\Spark\\SparkRecording\\cust_360\\raw_data\\{adhoc_date}\\customer_profile.csv"
    input_location2 = f"E:\\DERecording\\Spark\\SparkRecording\\cust_360\\raw_data\\{adhoc_date}\\customer_transcation.csv"

    # read the input file and generate DF on input_location, or file
    profile_df = spark.read.csv(input_location1, header=True, inferSchema=True)
    # profile_df.show(10, False)
    profile_df.printSchema() # instead of printSchema we can use dtypes()
    # profile_df.dtypes() # TypeError: 'list' object is not callable
    # print(profile_df.dtypes)
    transaction_df = spark.read.csv(input_location2, header=True, inferSchema=True)
    # transaction_df.show(10,False)
    transaction_df.printSchema()
    # print(transaction_df.dtypes) # this will show list of tuple with [('customer_id', 'int'),

    # Task 1 : Remove duplicates from both files profile and transactions
    #     dropDuplicates()

    # before dropDuplicate count is
    # print(profile_df.count()) # 100000
    # print(transaction_df.count()) # 100000

    # after removing duplicates
    # print(profile_df.dropDuplicates().count()) #100000
    # print(transaction_df.dropDuplicates().count())


    profile_df.show(5,False)

    # task 2: convert signup_date datatype from timestamp to to_date because timestamp hr:m:sec given in 00:00:00 for all record
    #ie convert signup_date column to to_date

    # so for this i mport to_date
    profile_df = profile_df.withColumn('signup_date',to_date(col('signup_date'), 'yyyy-MM-dd'))
    profile_df.printSchema()
    profile_df.show(5, False)

    # specific for date i.e. for each date we should have a unique id row
    # the logic for perticular date pick single unique record --> check test.py file

    # Task 3 : Remove duplicates on specific columns like ID column, signup_date , but specific for date i.e. for each date we should have a unique id row

    # remove duplicates from both dataset
    profile_df = profile_df.dropDuplicates(['customer_id', 'signup_date'])
    # print(profile_df.count()) #99996

    # transaction_df = transaction_df.dropDuplicates(['transaction_id'])
    # print(transaction_df.count()) # 60523

    # Task 4: extract day, month, year
    # so we can extract day, month, year from signup_date column

    profile_df = profile_df.withColumn('day', dayofmonth('signup_date')).withColumn('month',month('signup_date')).withColumn('year',year('signup_date'))

    profile_df.show(10,False)

    # Task 5: standardize category  and email values
    # category removes special character
    # email validation only pick those email whose ending with .com, .net,

    profile_df = profile_df.filter(col('email').rlike('.*\.(com|net)$'))
    # print(profile_df.select('email').distinct().show(25,False))

    # writing data

    output_location = f"E:\\DERecording\\Spark\\SparkRecording\\cust_360\\silver_layer\\{adhoc_date}\\customer_profile"

    profile_df.write.mode('overwrite').parquet(output_location)
    profile_df.repartition(2)


