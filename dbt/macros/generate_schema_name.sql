{#
  By default dbt builds schema names as "<target schema>_<custom schema>" (afp_silver_afp_gold).
  We want the custom schema exactly as written in dbt_project.yml: afp_silver, afp_gold.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
