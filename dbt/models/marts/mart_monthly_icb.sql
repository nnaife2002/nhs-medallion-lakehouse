-- Monthly appointments by ICB, with attendance and same-day access rates.
with joined as (
    select
        f.appointment_month,
        f.appt_status,
        f.time_between_book_and_appt,
        f.count_of_appointments,
        d.region_name,
        d.icb_code,
        d.icb_name
    from {{ ref('fct_appointments') }} as f
    left join {{ ref('dim_practice') }} as d
        on f.practice_key = d.practice_key
)

select
    appointment_month,
    region_name,
    icb_code,
    icb_name,
    sum(count_of_appointments) as total_appointments,
    sum(case when appt_status = 'Attended' then count_of_appointments else 0 end) as attended_appointments,
    sum(case when appt_status = 'DNA' then count_of_appointments else 0 end) as dna_appointments,
    sum(case when appt_status = 'Unknown' then count_of_appointments else 0 end) as unknown_status_appointments,
    sum(case when time_between_book_and_appt = 'Same Day' then count_of_appointments else 0 end) as same_day_appointments,
    round(
        100.0 * sum(case when appt_status = 'DNA' then count_of_appointments else 0 end)
        / nullif(sum(count_of_appointments), 0), 2
    ) as dna_rate_pct,
    round(
        100.0 * sum(case when time_between_book_and_appt = 'Same Day' then count_of_appointments else 0 end)
        / nullif(sum(count_of_appointments), 0), 2
    ) as same_day_rate_pct
from joined
group by
    appointment_month,
    region_name,
    icb_code,
    icb_name
