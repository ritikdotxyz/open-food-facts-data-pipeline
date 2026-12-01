{% macro silver_database_ddl() %}
create database if not exists {{ var('silver_database', 'off_silver') }}
{% endmacro %}


{% macro silver_table_ddl() %}
create external table if not exists {{ var('silver_database', 'off_silver') }}.off_products (
    code                 string,
    product_name         string,
    brands               array<string>,
    categories           array<string>,
    countries            array<string>,
    allergens            array<string>,
    ingredients_text     string,
    quantity             string,
    quantity_value       double,
    quantity_unit        string,
    nutriscore_grade     string,
    ecoscore_grade       string,
    nova_group           int,
    image_front_url      string,
    last_modified_at     timestamp,
    energy_kcal_100g     double,
    fat_100g             double,
    saturated_fat_100g   double,
    carbohydrates_100g   double,
    sugars_100g          double,
    fiber_100g           double,
    proteins_100g        double,
    salt_100g            double,
    sodium_100g          double,
    search_terms         array<string>,
    silver_processed_at  timestamp
)
stored as parquet
location 's3://{{ env_var("S3_SILVER_BUCKET") }}/{{ env_var("S3_SILVER_PREFIX") | trim("/") }}/'
{% endmacro %}