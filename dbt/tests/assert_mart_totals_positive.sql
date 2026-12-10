-- Singular test: every ICB/month must have at least one appointment.
-- Fails if any row is returned.
select
    appointment_month,
    icb_code,
    total_appointments
from {{ ref('mart_monthly_icb') }}
where total_appointments < 1
