-- Appointment facts at the source grain, keyed to dim_practice.
select
    md5(gp_code) as practice_key,
    appointment_month,
    gp_code,
    hcp_type,
    appt_mode,
    national_category,
    time_between_book_and_appt,
    appt_status,
    count_of_appointments
from {{ ref('stg_appointments') }}
