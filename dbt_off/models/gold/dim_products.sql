select
    product_code,
    product_name,
    element_at(brands, 1) as primary_brand,
    brands,
    cardinality(brands) as brand_count,
    categories,
    cardinality(categories) as category_count,
    countries,
    allergens,
    cardinality(allergens) > 0 as has_allergens,
    quantity,
    quantity_value,
    quantity_unit,

    nutriscore_grade,
    ecoscore_grade,
    nova_group,
    nova_group = 4 as is_ultra_processed,

    energy_kcal_100g,
    fat_100g,
    saturated_fat_100g,
    carbohydrates_100g,
    sugars_100g,
    fiber_100g,
    proteins_100g,
    salt_100g,
    sodium_100g,

    {{ traffic_light('sugars_100g', 5, 22.5) }} as sugar_level,
    {{ traffic_light('fat_100g', 3, 17.5) }} as fat_level,
    {{ traffic_light('saturated_fat_100g', 1.5, 5) }} as saturated_fat_level,
    {{ traffic_light('salt_100g', 0.3, 1.5) }} as salt_level,

    (
        energy_kcal_100g is not null
        and fat_100g is not null
        and saturated_fat_100g is not null
        and carbohydrates_100g is not null
        and sugars_100g is not null
        and proteins_100g is not null
        and salt_100g is not null
    ) as has_complete_nutrition,
    image_front_url is not null as has_image,
    image_front_url,
    cast(last_modified_at as date) as last_modified_date,
    search_terms,
    silver_processed_at
from {{ ref('stg_off_products') }}