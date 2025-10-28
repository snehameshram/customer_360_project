from pyspark.sql import SparkSession
import argparse
from datetime import datetime
from pyspark.sql.functions import to_date,col, to_timestamp, rank, row_number
from pyspark.sql.window import Window

if __name__ == '__main__':

    spark = SparkSession.builder.master('local[*]').appName("cust_360").getOrCreate()
    # print(spark)

    data = [
        (1, 'Ram', '2025-01-02 12:12:12'),
        (1, 'Sham', '2025-01-02 11:12:12'),
        (2, 'Sham', '2025-01-02 10:12:12'),
        (1, 'Manoj', '2025-01-03 10:12:12'),
        (2, 'Sham', '2025-01-03 11:12:12')
    ]

    df = spark.createDataFrame(data, ['cust_id', 'name', 'signup_date'])
    # df.show()
    # df.printSchema() # here signup_date is in string format so make it timestamp

    # this is string to to_date conversion
    df = df.withColumn('signup_date_val', to_date(col('signup_date'),'yyyy-MM-dd HH:mm:ss'))

    # this is date to timestamp conversion
    df = df.withColumn('signup_date', to_timestamp(col('signup_date'), 'yyyy-MM-dd HH:mm:ss'))

    # define window function

    window_spec = Window.partitionBy('signup_date_val','cust_id').orderBy(col('signup_date').desc())
    #
    print(
        df.withColumn('row_num',row_number().over(window_spec)).show()
    )
    print(
        df.withColumn('row_num',row_number().over(window_spec)).filter('row_num=1').drop('row_num').show()
    )
    #
    df.printSchema()

    # Note
    '''
    this validation will not be applicable for this project because our requirement is only about remove duplicates on specific column not higher occurence or latest records so we will go with dropDuplicate() method
    '''
