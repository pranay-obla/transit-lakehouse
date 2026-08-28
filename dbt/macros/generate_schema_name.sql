{% macro generate_schema_name(custom_schema_name, node) -%}
    {#-
        dbt's default concatenates target schema with the custom one,
        producing `gold_gold` and `gold_silver`. These tables are read by
        Trino, Spark and the dashboard by fully-qualified name, so the
        names need to be the ones the DDL and the docs actually say.
    -#}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
