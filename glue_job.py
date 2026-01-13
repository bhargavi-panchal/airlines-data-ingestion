import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
import re

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Script generated for node airport_dim
airport_dim_node1768155725529 = glueContext.create_dynamic_frame.from_catalog(database="airlines-datamart", table_name="dev_airlines_airports_dim",redshift_tmp_dir="s3://temp-s3-data-gds/airport_dim/", transformation_ctx="airport_dim_node1768155725529")

# Script generated for node daily_flights_data
daily_flights_data_node1768154808341 = glueContext.create_dynamic_frame.from_catalog(database="airlines-datamart", table_name="daily_flights", transformation_ctx="daily_flights_data_node1768154808341")

# Script generated for node Filter
Filter_node1768155086477 = Filter.apply(frame=daily_flights_data_node1768154808341, f=lambda row: (row["depdelay"] >= 60), transformation_ctx="Filter_node1768155086477")

# Script generated for node Join_for_dept_airport
airport_dim_node1768155725529DF = airport_dim_node1768155725529.toDF()
Filter_node1768155086477DF = Filter_node1768155086477.toDF()
Join_for_arrv_airport_node1768155800803 = DynamicFrame.fromDF(airport_dim_node1768155725529DF.join(Filter_node1768155086477DF, (airport_dim_node1768155725529DF['airport_id'] == Filter_node1768155086477DF['originairportid']), "right"), glueContext, "Join_for_arrv_airport_node1768155800803")

# Script generated for node modify_dept_airport_columns
modify_dept_airport_columns_node1768155956672 = ApplyMapping.apply(frame=Join_for_arrv_airport_node1768155800803, mappings=[("city", "string", "dep_city", "string"), ("name", "string", "dep_airport", "string"), ("state", "string", "dep_state", "string"), ("carrier", "string", "carrier", "string"), ("destairportid", "long", "destairportid", "long"), ("depdelay", "long", "dep_delay", "bigint"), ("arrdelay", "long", "arr_delay", "bigint")], transformation_ctx="modify_dept_airport_columns_node1768155956672")

# Script generated for node Join_for_arrv_airport
modify_dept_airport_columns_node1768155956672DF = modify_dept_airport_columns_node1768155956672.toDF()
airport_dim_node1768155725529DF = airport_dim_node1768155725529.toDF()
Join_for_dep_airport_node1768156145166 = DynamicFrame.fromDF(modify_dept_airport_columns_node1768155956672DF.join(airport_dim_node1768155725529DF, (modify_dept_airport_columns_node1768155956672DF['destairportid'] == airport_dim_node1768155725529DF['airport_id']), "left"), glueContext, "Join_for_dep_airport_node1768156145166")

# Script generated for node modify_arrival_airport_columns
modify_arrival_airport_columns_node1768156220763 = ApplyMapping.apply(frame=Join_for_dep_airport_node1768156145166, mappings=[("carrier", "string", "carrier", "string"), ("dep_state", "string", "dep_state", "string"), ("state", "string", "arr_state", "string"), ("arr_delay", "bigint", "arr_delay", "long"), ("city", "string", "arr_city", "string"), ("name", "string", "arr_airport", "string"), ("dep_city", "string", "dep_city", "string"), ("dep_delay", "bigint", "dep_delay", "long"), ("dep_airport", "string", "dep_airport", "string")], transformation_ctx="modify_arrival_airport_columns_node1768156220763")

# Script generated for node redshift_target_table
redshift_target_table_node1768158145939 = glueContext.write_dynamic_frame.from_catalog(frame=modify_arrival_airport_columns_node1768156220763, database="airlines-datamart", table_name="dev_airlines_daily_flights_fact", redshift_tmp_dir="s3://temp-s3-data-gds/airport_dim/", transformation_ctx="redshift_target_table_node1768158145939")

job.commit()