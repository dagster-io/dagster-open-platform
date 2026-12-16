{# Last month a Maxio line carries ARR: the month before its end date, or its end month when it ends
   on a month's last day. Never before the start month, so a line within one month keeps that month. #}
{% macro maxio_last_arr_month(start_date, end_date) -%}
    greatest(
        date_trunc('month', {{ start_date }}),
        date_trunc('month', iff({{ end_date }} = last_day({{ end_date }}), {{ end_date }}, dateadd('month', -1, {{ end_date }})))
    )
{%- endmacro %}
