{#
    Returns a SQL predicate restricting rows to the daily partition window passed
    by Dagster as dbt vars `min_date` (inclusive) and `max_date` (exclusive).

    When the vars are absent (e.g. a manual full `dbt build` or full-refresh), it
    falls back to `1 = 1` so the model processes all rows. This lets the same model
    run both per-partition (Dagster daily schedule) and as a full rebuild.

    Usage:
        where {{ daily_partition_filter('pickup_datetime') }}
#}
{% macro daily_partition_filter(date_column) -%}
    {%- if var('min_date', none) is not none -%}
        cast({{ date_column }} as date) >= cast('{{ var('min_date') }}' as date)
        and cast({{ date_column }} as date) < cast('{{ var('max_date') }}' as date)
    {%- else -%}
        1 = 1
    {%- endif -%}
{%- endmacro %}
