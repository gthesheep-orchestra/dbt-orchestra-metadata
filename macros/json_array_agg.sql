{% macro json_array_agg(expression, order_by) %}
    {{ return(adapter.dispatch('json_array_agg', 'orchestra_metadata')(expression, order_by)) }}
{% endmacro %}

{% macro default__json_array_agg(expression, order_by) %}
    {% do exceptions.raise_compiler_error(
        'json_array_agg is not implemented for adapter "' ~ adapter.type() ~ '". '
        ~ 'Add a ' ~ adapter.type() ~ '__json_array_agg macro in the orchestra_metadata project.'
    ) %}
{% endmacro %}

{% macro bigquery__json_array_agg(expression, order_by) %}
    to_json_string(array_agg({{ expression }} order by {{ order_by }}))
{% endmacro %}

{% macro duckdb__json_array_agg(expression, order_by) %}
    cast(to_json(list({{ expression }} order by {{ order_by }})) as varchar)
{% endmacro %}
