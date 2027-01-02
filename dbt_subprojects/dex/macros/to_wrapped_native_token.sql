{% macro to_wrapped_native_token(
        blockchain,    
        from_column_name,
        to_column_name    
    )
%}
{% if blockchain == 'ethereum' %}
CASE 
        WHEN {{from_column_name}} = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee THEN 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2 
        ELSE {{from_column_name}}
    END AS {{to_column_name}}
{% elif blockchain in ('optimism', 'base', 'unichain') %}
CASE 
        WHEN {{from_column_name}} = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee THEN 0x4200000000000000000000000000000000000006 
        ELSE {{from_column_name}}
    END AS {{to_column_name}}
{% elif blockchain == 'gnosis' %}
CASE 
        WHEN {{from_column_name}} = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee THEN 0xe91d153e0b41518a2ce8dd3d7944fa863463a97d -- XDAI / WXDAI 
        ELSE {{from_column_name}}
    END AS {{to_column_name}}
{% elif blockchain == 'plasma' %}
CASE 
        WHEN {{from_column_name}} = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee THEN 0x6100e367285b01f48d07953803a2d8dca5d19873 -- XPL / WXPL
        ELSE {{from_column_name}}
    END AS {{to_column_name}}
{% elif blockchain == 'hyperevm' %}
CASE 
        WHEN {{from_column_name}} = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee THEN 0x5555555555555555555555555555555555555555 -- HYPE / WHYPE
        ELSE {{from_column_name}}
    END AS {{to_column_name}}
{% elif blockchain == 'robinhood' %}
CASE 
        WHEN {{from_column_name}} = 0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee THEN 0x0bd7d308f8e1639fab988df18a8011f41eacad73 -- ETH / WETH
        ELSE {{from_column_name}}
    END AS {{to_column_name}}
{% endif %}

{% endmacro %}
