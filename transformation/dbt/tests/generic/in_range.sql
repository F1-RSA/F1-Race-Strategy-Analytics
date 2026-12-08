-- Fails for every value outside [min_value, max_value]; a bound that is not given is not checked.
-- NULL passes: missing values are the job of not_null.
{% test in_range(model, column_name, min_value=none, max_value=none) %}
select {{ column_name }}
from {{ model }}
where false
{% if min_value is not none %}    or {{ column_name }} < {{ min_value }}{% endif %}
{% if max_value is not none %}    or {{ column_name }} > {{ max_value }}{% endif %}
{% endtest %}
