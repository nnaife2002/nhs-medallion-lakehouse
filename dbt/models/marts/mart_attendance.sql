-- Access and attendance by how long patients waited between booking and
-- their appointment, per month and region.
with base as (
    select
        f.appointment_month,
        d.region_name,
        f.time_between_book_and_appt,
        sum(f.count_of_appointments) as appointments,
        sum(case when f.appt_status = 'Attended' then f.count_of_appointments else 0 end) as attended_appointments,
        sum(case when f.appt_status = 'DNA' then f.count_of_appointments else 0 end) as dna_appointments
    from {{ ref('fct_appointments') }} as f
    left join {{ ref('dim_practice') }} as d
        on f.practice_key = d.practice_key
    group by
        f.appointment_month,
        d.region_name,
        f.time_between_book_and_appt
)

select
    appointment_month,
    region_name,
    time_between_book_and_appt,
    appointments,
    attended_appointments,
    dna_appointments,
    round(
        100.0 * dna_appointments / nullif(appointments, 0), 2
    ) as dna_rate_pct
from base
