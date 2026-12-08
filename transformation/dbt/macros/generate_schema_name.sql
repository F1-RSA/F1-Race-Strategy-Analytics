{#
  dbt's default builds <target schema>_<custom schema>, for example f1_staging_f1_marts. The
  datasets already exist (Terraform) and the service account may write only to them, so the custom
  schema is used unchanged. Consequence: there is no separate schema per developer.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
