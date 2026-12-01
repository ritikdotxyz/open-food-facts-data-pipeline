
{% macro traffic_light(column, low, high) %}
case
    when {{ column }} is null then null
    when {{ column }} <= {{ low }} then 'low'
    when {{ column }} <= {{ high }} then 'medium'
    else 'high'
end
{% endmacro %}


{% macro nutrition_summary(relation, array_column, dim_name) %}
select
    {{ dim_name }},
    count(*) as product_count,
    round(100.0 * count_if(nutriscore_grade in ('a', 'b'))
        / nullif(count_if(nutriscore_grade is not null), 0), 1) as pct_nutriscore_a_b,
    round(100.0 * count_if(nutriscore_grade in ('d', 'e'))
        / nullif(count_if(nutriscore_grade is not null), 0), 1) as pct_nutriscore_d_e,
    round(100.0 * count_if(is_ultra_processed)
        / nullif(count_if(nova_group is not null), 0), 1) as pct_ultra_processed,
    round(avg(energy_kcal_100g), 1) as avg_energy_kcal_100g,
    round(avg(fat_100g), 2) as avg_fat_100g,
    round(avg(saturated_fat_100g), 2) as avg_saturated_fat_100g,
    round(avg(sugars_100g), 2) as avg_sugars_100g,
    round(avg(proteins_100g), 2) as avg_proteins_100g,
    round(avg(salt_100g), 2) as avg_salt_100g,
    round(100.0 * count_if(has_complete_nutrition) / count(*), 1) as pct_complete_nutrition
from {{ relation }}
cross join unnest({{ array_column }}) as t({{ dim_name }})
group by {{ dim_name }}
having count(*) >= {{ var('min_group_size', 3) }}
{% endmacro %}