{% macro dlt_child_table(relation, value_column) %}
    {# dlt only creates a child table once a row has a value for it, so fall back to no rows. #}
    {% if execute and load_relation(relation) is not none %}
        select
            _dlt_parent_id,
            _dlt_list_idx,
            {{ value_column }}
        from {{ relation }}
    {% else %}
        select
            cast(null as {{ dbt.type_string() }}) as _dlt_parent_id,
            cast(null as {{ dbt.type_int() }}) as _dlt_list_idx,
            cast(null as {{ dbt.type_string() }}) as {{ value_column }}
        limit 0
    {% endif %}
{% endmacro %}
