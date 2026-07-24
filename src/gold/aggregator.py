from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    count,
    avg,
    collect_set,
    concat_ws,
    
)


def build_city_summary(df: DataFrame) -> DataFrame:

    gold_df = ( 
        df.groupBy("city").agg(
        count("*").alias("total_customers"),
        avg("age").alias("average_age"),
        collect_set("name").alias("customer_names")
    )
    .withColumn(
        "customer_names",
        concat_ws(", ", "customer_names")
                
            )
    )
    return gold_df
   
    
    


