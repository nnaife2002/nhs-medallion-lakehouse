select
    gp_code,
    gp_name,
    supplier,
    pcn_code,
    pcn_name,
    sub_icb_location_code,
    sub_icb_location_name,
    icb_code,
    icb_name,
    region_code,
    region_name
from {{ source('silver', 'practices') }}
