{#
  Deterministic hash of several columns, the same idea as dbt_utils.generate_surrogate_key
  without needing the package: nulls become a fixed token so (a, null) != (a, '').
#}
{% macro surrogate_key(columns) -%}
    md5(concat_ws('|',
    {%- for col in columns %}
        coalesce(cast({{ col }} as varchar), '_null_'){{ "," if not loop.last }}
    {%- endfor %}
    ))
{%- endmacro %}
