{% macro is_blank(column_name) -%}
({{ column_name }} is null or trim(cast({{ column_name }} as string)) = '')
{%- endmacro %}
