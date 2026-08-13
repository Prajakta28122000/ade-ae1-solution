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

DATABASE = "ade-ae1-task1-data-lake-db"
SRC_TABLE = "streaming" 
CLEANED_PATH = "s3://ade-ae1-task1-data-lake/cleaned/crossref/"

# --- 1. Read raw streaming data from the Glue Data Catalog ---
raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database=DATABASE, table_name=SRC_TABLE
)
df = raw_dyf.toDF()

# --- 2. FLATTEN the date. Crossref hides it in a struct field 'date-parts',
#        Prefer 'issued'; fall back to 'published'. getField/getItem take the
#        literal names, which sidesteps the hyphen in 'date-parts'. ---
def first_date_parts(struct_name):
    return F.col(struct_name).getField("date-parts").getItem(0)  # -> [y, m, d]

dp = F.coalesce(first_date_parts("issued"), first_date_parts("published"))
year = dp.getItem(0)
month = F.coalesce(dp.getItem(1), F.lit(1))   # default missing month/day to 1
day = F.coalesce(dp.getItem(2), F.lit(1))
published_date = F.make_date(year, month, day)  # null if year is null/invalid

# --- 3. FLATTEN arrays: title / venue are arrays, take the first element;
#        author is an array of structs -> derive a count and first surname ---
title = F.col("title").getItem(0)
container_title = F.col("container-title").getItem(0)
short_container = F.col("short-container-title").getItem(0)
author_count = F.when(F.col("author").isNotNull(), F.size("author")).otherwise(0)
first_author = F.col("author").getItem(0).getField("family")

# --- 4. Project a flat, snake_case analytical schema ---
clean = df.select(
    F.col("doi"),
    F.col("type"),
    title.alias("title"),
    container_title.alias("container_title"),
    short_container.alias("short_container_title"),
    F.col("publisher"),
    F.col("publisher-location").alias("publisher_location"),
    author_count.alias("author_count"),
    first_author.alias("first_author"),
    published_date.alias("published_date"),
    year.alias("published_year"),
    F.col("reference-count").alias("reference_count"),
    F.col("is-referenced-by-count").alias("is_referenced_by_count"),
    F.col("references-count").alias("references_count"),
    F.col("score"),                              # search-relevance, not intrinsic
    F.col("language"),
    F.col("volume"),
    F.col("issue"),
    F.col("page"),
    F.col("issn").getItem(0).alias("issn"),
    F.col("url"),
    F.col("member"),
)

# --- 5. CLEAN: trim the string fields ---
for c in ["title", "container_title", "short_container_title",
          "publisher", "publisher_location", "first_author"]:
    clean = clean.withColumn(c, F.trim(F.col(c)))

# --- 6. VALIDATE + DE-DUPLICATE.
#        Repeated Crossref calls returned the SAME default result set, so the
#        raw zone is full of duplicate DOIs. dropDuplicates collapses them —
#        expect the count to fall well below the raw record total. ---
clean = clean.dropDuplicates(["doi"])
clean = clean.filter(F.col("doi").isNotNull() & F.col("title").isNotNull())
# 'type' is the partition key, so it must never be null
clean = clean.withColumn("type", F.coalesce(F.col("type"), F.lit("unknown")))
clean = clean.withColumn("cleaned_at", F.current_timestamp())

# --- 7. Write cleaned zone as Parquet, partitioned by work type (category) ---
clean.write.mode("overwrite").partitionBy("type").parquet(CLEANED_PATH)

print(f"Cleaned Crossref rows written: {clean.count()}")
job.commit()