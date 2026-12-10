-- Practice dimension: one row per GP practice, with its place in the
-- NHS organisation hierarchy (practice -> PCN -> sub-ICB -> ICB -> region).
select
    md5(gp_code) as practice_key,
    gp_code as practice_code,
    gp_name as practice_name,
    supplier,
    pcn_code,
    pcn_name,
    sub_icb_location_code,
    sub_icb_location_name,
    icb_code,
    icb_name,
    region_code,
    region_name
from {{ ref('stg_practices') }}
