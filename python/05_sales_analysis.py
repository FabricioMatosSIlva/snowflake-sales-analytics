from snowflake.snowpark.context import get_active_session
from snowflake.snowpark.functions import (
    col, sum as sum_, count, avg, round as round_
)

# nitialize Snowpark session
session = get_active_session()
session.use_warehouse("SALES_WH")

# load sales data
sales = session.table(
    "SALES_PROJECT.ANALYTICS.VW_SALES"
)

# data quality validation
total_records = sales.count()
unique_sales = sales.select("SALE_ID").distinct().count()

assert total_records > 0, "Empty dataset"
assert total_records == unique_sales, "Duplicate sales detected"

print("Data quality validation: PASSED")
print(f"Total records: {total_records}")

# revenue analysis by region
regional_sales = sales.group_by("REGION").agg(
    count("SALE_ID").alias("TOTAL_SALES"),
    sum_("QUANTITY").alias("TOTAL_UNITS"),
    sum_("TOTAL_REVENUE").alias("REVENUE"),
    round_(avg("TOTAL_REVENUE"), 2).alias("AVG_TICKET")
)

# display results
regional_sales.sort(
    col("REVENUE").desc()
).show()

# persist analytical results
regional_sales.write.mode("overwrite").save_as_table(
    "SALES_PROJECT.ANALYTICS.REGIONAL_SALES_SUMMARY"
)

print("Pipeline completed successfully.")

from snowflake.snowpark.context import get_active_session

session = get_active_session()

session.sql("""
    SELECT
        CURRENT_ROLE(),
        CURRENT_DATABASE(),
        CURRENT_SCHEMA(),
        CURRENT_WAREHOUSE()
""").show()

sales = session.table(
    "SALES_PROJECT.ANALYTICS.VW_SALES"
)

sales.show()