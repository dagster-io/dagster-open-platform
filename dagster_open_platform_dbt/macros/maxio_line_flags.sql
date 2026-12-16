{# Boolean product-category flags for a Maxio transaction line, from its item code and name. #}
{% macro maxio_line_flags(item_code='item_code', item_name='item_name') -%}
        {{ item_code }} = '1001' or lower({{ item_name }}) like '%credit%' as is_credit_line,
        coalesce({{ item_code }}, '') in ('1002', '2004', '2006', '2010', 'Unlimited-Launcher+Seats')
            or lower({{ item_name }}) like '%seat%' as is_seat_line,
        {{ item_code }} = '1004'
            or lower({{ item_name }}) like '%serverless%'
            or lower({{ item_name }}) like '%deployment minute%' as is_serverless_minutes_line,
        lower({{ item_name }}) like '%step execution minute%' as is_run_duration_minutes_line,
        coalesce({{ item_code }}, '') in ('2005', '2007', '2011', '2013', '2015', '2016')
            or lower({{ item_name }}) like '%concurrency%'
            or lower({{ item_name }}) like '%slot%' as is_concurrency_slot_line,
        coalesce({{ item_code }}, '') in ('2013', '2016')
            or lower({{ item_name }}) like '%burst%' as is_burst_slot_line,
        {{ item_code }} in ('2001', '2002') and lower({{ item_name }}) like '%capacity plan%' as is_capacity_plan_line,
        {{ item_code }} = '1003'
            or lower({{ item_name }}) like '%platform%'
            or lower({{ item_name }}) like '%flat fee%'
            or lower({{ item_name }}) like 'dagster pro%'
            or lower({{ item_name }}) like 'dagster enterprise%' as is_platform_fee_line,
        {{ item_code }} = '9999' or lower({{ item_name }}) like '%discount%' as is_discount_line
{%- endmacro %}
