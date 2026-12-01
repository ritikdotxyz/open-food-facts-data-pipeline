import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# silver column -> (key inside the nested "nutriments" object, max plausible value per 100 g)
NUTRIENTS = {
    "energy_kcal_100g": ("energy-kcal_100g", 900),
    "fat_100g": ("fat_100g", 100),
    "saturated_fat_100g": ("saturated-fat_100g", 100),
    "carbohydrates_100g": ("carbohydrates_100g", 100),
    "sugars_100g": ("sugars_100g", 100),
    "fiber_100g": ("fiber_100g", 100),
    "proteins_100g": ("proteins_100g", 100),
    "salt_100g": ("salt_100g", 100),
    "sodium_100g": ("sodium_100g", 100),
}

# Everything is read as a string and converted explicitly later. Open Food Facts mixes
# numbers and strings in the same field, and a type clash would otherwise null the row.
_STRING_FIELDS = [
    "code",
    "product_name",
    "brands",
    "categories",
    "countries",
    "quantity",
    "nutriscore_grade",
    "nova_group",
    "ecoscore_grade",
    "ingredients_text",
    "allergens",
    "image_front_url",
    "last_modified_t",
]

RAW_SCHEMA = T.StructType(
    [T.StructField(name, T.StringType()) for name in _STRING_FIELDS]
    + [
        T.StructField(
            "nutriments",
            T.StructType(
                [
                    T.StructField(key, T.StringType())
                    for key, _ in NUTRIENTS.values()
                ]
            ),
        )
    ]
)


def _clean_str(c):
    """Collapse whitespace, trim, and turn '' into NULL."""
    s = F.trim(F.regexp_replace(c, r"\s+", " "))
    return F.when(s == "", F.lit(None)).otherwise(s)


def _to_list(c, strip_lang_prefix=True):
    """'en:Nuts, en:Peanuts' -> ['nuts', 'peanuts'] (lowercased, de-duplicated, no empties)."""
    items = F.split(F.coalesce(c, F.lit("")), ",")

    def normalise(x):
        x = F.lower(F.trim(x))
        return (
            F.regexp_replace(x, r"^[a-z]{2}:", "") if strip_lang_prefix else x
        )

    return F.array_distinct(
        F.filter(F.transform(items, normalise), lambda x: x != "")
    )


def _grade(name):
    """Nutri-Score / Eco-Score: keep only a-e, everything else becomes NULL."""
    g = F.lower(F.trim(F.col(name)))
    return F.when(g.rlike("^[a-e]$"), g)


def build_spark(region):
    session = (
        SparkSession.builder.appName("off-bronze-to-silver")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.2")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    return session


def read_bronze(spark, base_path):
    reader = spark.read.schema(RAW_SCHEMA)
    return reader.json(f"{base_path}/*/*.jsonl")


def transform(raw: DataFrame) -> DataFrame:
    base = raw.select("*", F.col("_metadata.file_path").alias("source_file"))

    # .../<search-term>/search_x.jsonl  or  .../<search-term>/products/<barcode>.json
    search_term = F.regexp_extract(
        "source_file", r"/([^/]+)/(?:products/)?[^/]+$", 1
    )

    qty_pattern = (
        r"^\s*(\d+(?:[.,]\d+)?)\s*([A-Za-z]+)\s*$"  # "500 g", "1,5 L"
    )
    qty_value = F.regexp_replace(
        F.regexp_extract("quantity", qty_pattern, 1), ",", "."
    )
    qty_unit = F.lower(F.regexp_extract("quantity", qty_pattern, 2))

    image = _clean_str(F.col("image_front_url"))
    nova = F.expr("try_cast(nova_group as int)")

    cols = [
        F.regexp_replace(F.trim(F.col("code")), r"\D", "").alias("code"),
        _clean_str(F.col("product_name")).alias("product_name"),
        _to_list(F.col("brands"), strip_lang_prefix=False).alias("brands"),
        _to_list(F.col("categories")).alias("categories"),
        _to_list(F.col("countries")).alias("countries"),
        _to_list(F.col("allergens")).alias("allergens"),
        _clean_str(F.col("ingredients_text")).alias("ingredients_text"),
        _clean_str(F.col("quantity")).alias("quantity"),
        F.when(qty_value != "", qty_value.cast("double")).alias(
            "quantity_value"
        ),
        F.when(qty_unit != "", qty_unit).alias("quantity_unit"),
        _grade("nutriscore_grade").alias("nutriscore_grade"),
        _grade("ecoscore_grade").alias("ecoscore_grade"),
        F.when(nova.between(1, 4), nova).alias("nova_group"),
        F.when(image.rlike("^https?://"), image).alias("image_front_url"),
        F.timestamp_seconds(
            F.expr("try_cast(last_modified_t as bigint)")
        ).alias("last_modified_at"),
        search_term.alias("search_term"),
    ]

    # Flatten nutriments: typed doubles, out-of-range values become NULL
    for out_name, (key, upper) in NUTRIENTS.items():
        value = F.expr(f"try_cast(nutriments.`{key}` as double)")
        cols.append(F.when(value.between(0, upper), value).alias(out_name))

    df = base.select(*cols).filter(
        F.col("code").rlike(r"^\d{8,14}$")
    )  # EAN-8 .. GTIN-14

    # One row per barcode: keep the newest record, remember every search term it came from
    by_code = Window.partitionBy("code")
    newest_first = by_code.orderBy(F.col("last_modified_at").desc_nulls_last())
    return (
        df.withColumn(
            "search_terms",
            F.array_sort(F.collect_set("search_term").over(by_code)),
        )
        .withColumn("_rn", F.row_number().over(newest_first))
        .filter("_rn = 1")
        .drop("_rn", "search_term")
        .withColumn("silver_processed_at", F.current_timestamp())
    )


def main():
    BRONZE_BUCKET = os.getenv("S3_BRONZE_BUCKET")
    BRONZE_PREFIX = os.getenv("S3_BRONZE_PREFIX")
    SILVER_BUCKET = os.getenv("S3_SILVER_BUCKET")
    SILVER_PREFIX = os.getenv("S3_SILVER_PREFIX")
    AWS_REGION = os.getenv("AWS_REGION")

    # s3 paths
    bronze_path = f"s3a://{BRONZE_BUCKET}/{BRONZE_PREFIX.strip('/')}"
    silver_path = f"s3a://{SILVER_BUCKET}/{SILVER_PREFIX.strip('/')}"

    # bronze_path = "data"
    # silver_path = "ata_cleaned"

    spark = build_spark(AWS_REGION)
    spark.sparkContext.setLogLevel("WARN")

    print(f"Reading bronze: {bronze_path}")
    silver = transform(read_bronze(spark, bronze_path).cache())

    total = silver.count()
    print(f"Silver rows (unique valid barcodes): {total}")

    silver.printSchema()
    silver.write.mode("overwrite").parquet(silver_path)
    print(f"Wrote silver to: {silver_path}")
    spark.stop()


if __name__ == "__main__":
    main()
