import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

# --- Glue boilerplate ---
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 'M/d/yy' (2-digit year) is parsed leniently by the LEGACY policy; the strict
# Spark 3 parser can return SILENT nulls here, and step 6 drops rows whose
# date_occurred is null — a silent parse failure would empty the whole output.
spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")

DATABASE = "ade-ae1-task1-data-lake-db"
SRC_TABLE = "batch" 
CLEANED_PATH = "s3://ade-ae1-task1-data-lake/cleaned/collisions/"

# --- 1. Read raw batch data from the Glue Data Catalog (crawler output) ---
raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE, table_name=SRC_TABLE
)
df = raw_dyf.toDF()

# --- 2. NORMALISE column names: crawler kept the header's spaces ---
rename_map = {
    "dr number": "dr_number", "date reported": "date_reported",
    "date occurred": "date_occurred", "time occurred": "time_occurred",
    "area id": "area_id", "area name": "area_name",
    "reporting district": "reporting_district", "crime code": "crime_code",
    "crime code description": "crime_code_description", "mo codes": "mo_codes",
    "victim age": "victim_age", "victim sex": "victim_sex",
    "victim descent": "victim_descent", "premise code": "premise_code",
    "premise description": "premise_description", "cross street": "cross_street",
}
for old, new in rename_map.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)

# --- 3. NORMALISE dates: 'M/d/yy' string (e.g. 9/2/21) -> proper DATE ---
fmt = "M/d/yy"
df = df.withColumn("date_reported", F.to_date(F.col("date_reported"), fmt))
df = df.withColumn("date_occurred", F.to_date(F.col("date_occurred"), fmt))

# --- 4. NORMALISE time: HHMM integer (2130) -> 'HH:mm' string (21:30) ---
t = F.lpad(F.col("time_occurred").cast("string"), 4, "0")
df = df.withColumn(
    "time_occurred", F.concat_ws(":", F.substring(t, 1, 2), F.substring(t, 3, 2))
)

# --- 5. CLEAN string fields: trim, standardise casing, collapse padding ---
df = df.withColumn("victim_sex", F.upper(F.trim(F.col("victim_sex"))))
df = df.withColumn("victim_descent", F.upper(F.trim(F.col("victim_descent"))))
df = df.withColumn("area_name", F.trim(F.col("area_name")))
# address/cross_street carry runs of padding spaces -> collapse to one space
for c in ["address", "cross_street"]:
    df = df.withColumn(c, F.regexp_replace(F.trim(F.col(c)), r"\s+", " "))

# split 'location' "(34.063, -118.3141)" into numeric lat/lon; (0,0) -> null
df = df.withColumn("latitude", F.regexp_extract("location", r"\(([-0-9.]+),", 1).cast("double"))
df = df.withColumn("longitude", F.regexp_extract("location", r",\s*([-0-9.]+)\)", 1).cast("double"))
df = df.withColumn("latitude", F.when(F.col("latitude") != 0, F.col("latitude")))
df = df.withColumn("longitude", F.when(F.col("longitude") != 0, F.col("longitude")))

# --- 6. VALIDATE: replace placeholders, drop unusable rows, de-duplicate ---
df = df.withColumn(                          # age <= 0 is 'unknown' placeholder
    "victim_age",
    F.when(F.col("victim_age") > 0, F.col("victim_age")).otherwise(F.lit(None))
)
df = df.withColumn(                          # keep only meaningful sex codes
    "victim_sex",
    F.when(F.col("victim_sex").isin("M", "F", "X"), F.col("victim_sex")).otherwise(F.lit(None))
)
df = df.dropDuplicates(["dr_number"]).filter(
    F.col("dr_number").isNotNull() & F.col("date_occurred").isNotNull()
)

# --- 7. Partition column + provenance ---
df = df.withColumn("year", F.year("date_occurred"))
df = df.withColumn("cleaned_at", F.current_timestamp())

# --- 8. Write cleaned zone as partitioned Parquet ---
df.write.mode("overwrite").partitionBy("year").parquet(CLEANED_PATH)

print(f"Cleaned rows written: {df.count()}")
job.commit()