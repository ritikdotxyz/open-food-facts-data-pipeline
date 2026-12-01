select
    {{ dim_key('product_code') }} as product_key,
    {{ dim_key('element_at(brands, 1)') }} as brand_key,
    {{ dim_key('nutriscore_grade') }} as nutriscore_key,
    {{ dim_key('nova_group') }} as nova_key,
    {{ dim_key('ecoscore_grade') }} as ecoscore_key,
    coalesce(cast(date_format(cast(last_modified_at as date), '%Y%m%d') as integer), -1) as last_modified_date_key,

    product_code,

    energy_kcal_100g,
    fat_100g,
    saturated_fat_100g,
    carbohydrates_100g,
    sugars_100g,
    fiber_100g,
    proteins_100g,
    salt_100g,
    sodium_100g,
    cardinality(categories) as category_count,
    cardinality(countries) as country_count,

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
    ) as has_complete_nutrition
from {{ ref('stg_off_products') }}