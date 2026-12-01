with brands as (
    select distinct element_at(brands, 1) as brand_name
    from {{ ref('stg_off_products') }}
    where element_at(brands, 1) is not null
)

select
    {{ dim_key('brand_name') }} as brand_key,
    brand_name,
    false as is_unknown
from brands

union all

select
    {{ dim_key("'unknown'") }} as brand_key,
    'unknown' as brand_name,
    true as is_unknown