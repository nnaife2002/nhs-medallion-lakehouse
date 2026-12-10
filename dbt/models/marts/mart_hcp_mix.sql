-- Workforce mix: share of appointments by healthcare-professional type
-- (GP, other practice staff, unknown) per month and region.
with base as (
    select
        f.appointment_month,
        d.region_name,
        f.hcp_type,
        sum(f.count_of_appointments) as appointments
    from {{ ref('fct_appointments') }} as f
    left join {{ ref('dim_practice') }} as d
        on f.practice_key = d.practice_key
    group by
        f.appointment_month,
        d.region_name,
        f.hcp_type
)

select
    appointment_month,
    region_name,
    hcp_type,
    appointments,
    round(
        100.0 * appointments
        / nullif(sum(appointments) over (
            partition by appointment_month, region_name
        ), 0), 2
    ) as share_of_region_pct
from base
