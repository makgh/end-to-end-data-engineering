{% macro rain_bucket(precipitation_mm) -%}
    case
        when {{ precipitation_mm }} is null then 'unknown'
        when {{ precipitation_mm }} < 1 then '1. dry (<1 mm)'
        when {{ precipitation_mm }} < 10 then '2. light (1-10 mm)'
        else '3. heavy (10+ mm)'
    end
{%- endmacro %}

{% macro temperature_bucket(temp_c) -%}
    case
        when {{ temp_c }} is null then 'unknown'
        when {{ temp_c }} < 0 then '1. freezing (<0 C)'
        when {{ temp_c }} < 10 then '2. cold (0-10 C)'
        when {{ temp_c }} < 20 then '3. mild (10-20 C)'
        else '4. warm (20+ C)'
    end
{%- endmacro %}
