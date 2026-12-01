{% macro dim_key(expression) %}
  {{ dbt_utils.generate_surrogate_key(["coalesce(cast(" ~ expression ~ " as varchar), 'unknown')"]) }}
{% endmacro %}