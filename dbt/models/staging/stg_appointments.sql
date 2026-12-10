select
    appointment_month,
    gp_code,
    gp_name,
    supplier,
    pcn_code,
    pcn_name,
    sub_icb_location_code,
    sub_icb_location_name,
    hcp_type,
    appt_mode,
    national_category,
    time_between_book_and_appt,
    appt_status,
    count_of_appointments
from {{ source('silver', 'appointments') }}
