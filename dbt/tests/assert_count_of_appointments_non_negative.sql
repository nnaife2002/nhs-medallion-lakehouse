-- Singular test: appointment counts must never be negative.
-- Fails if any row is returned.
select
    practice_key,
    appointment_month,
    count_of_appointments
from {{ ref('fct_appointments') }}
where count_of_appointments < 0
