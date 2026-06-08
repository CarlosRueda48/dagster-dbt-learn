-- ============================================================
-- Custom generic tests for data quality
-- Usage in schema.yml:
--
--   columns:
--     - name: fare_amount
--       tests:
--         - test_positive_value          # checks column > 0
--
--     - name: passenger_count
--       tests:
--         - test_within_range:
--             min_value: 1
--             max_value: 9
-- ============================================================


{% test test_positive_value(model, column_name) %}

-- Fails (returns rows) when column_name <= 0 or is NULL.
select *
from {{ model }}
where {{ column_name }} <= 0
   or {{ column_name }} is null

{% endtest %}


{% test test_within_range(model, column_name, min_value, max_value) %}

-- Fails (returns rows) when column_name is outside [min_value, max_value]
-- or is NULL.
select *
from {{ model }}
where
    {{ column_name }} is null
    or {{ column_name }} < {{ min_value }}
    or {{ column_name }} > {{ max_value }}

{% endtest %}
