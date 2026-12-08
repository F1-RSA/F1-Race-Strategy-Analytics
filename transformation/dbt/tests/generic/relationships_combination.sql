-- Fails for every row whose key of several columns has no parent. A row with a NULL in one of the
-- columns has no reference and is not checked (as in dbt's built-in relationships test).
{% test relationships_combination(model, columns, to, to_columns) %}
select
    {% for column in columns %}child.{{ column }}{{ ", " if not loop.last }}{% endfor %}
from {{ model }} as child
left join {{ to }} as parent
    on {% for column in columns %}child.{{ column }} = parent.{{ to_columns[loop.index0] }}
    {% if not loop.last %}and {% endif %}{% endfor %}
where {% for column in columns %}child.{{ column }} is not null and {% endfor %}
    parent.{{ to_columns[0] }} is null
{% endtest %}
