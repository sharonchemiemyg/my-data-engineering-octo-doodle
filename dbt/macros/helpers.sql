{% macro generate_surrogate_key(field_list) %}
    {{ dbt_utils.generate_surrogate_key(field_list) }}
{% endmacro %}


{% macro current_timestamp_utc() %}
    cast(current_timestamp at time zone 'UTC' as timestamp)
{% endmacro %}


{% macro safe_divide(numerator, denominator) %}
    case when {{ denominator }} = 0 then null
         else {{ numerator }} / {{ denominator }}
    end
{% endmacro %}