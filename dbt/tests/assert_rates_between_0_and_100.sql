-- Singular test: every rate in the gold marts must be between 0 and 100.
-- Fails if any row is returned.
select 'mart_monthly_icb.dna_rate_pct' as check_name, appointment_month, icb_code
from {{ ref('mart_monthly_icb') }}
where dna_rate_pct < 0 or dna_rate_pct > 100
union all
select 'mart_monthly_icb.same_day_rate_pct', appointment_month, icb_code
from {{ ref('mart_monthly_icb') }}
where same_day_rate_pct < 0 or same_day_rate_pct > 100
union all
select 'mart_mode_share.share_of_region_pct', appointment_month, region_name
from {{ ref('mart_mode_share') }}
where share_of_region_pct < 0 or share_of_region_pct > 100
union all
select 'mart_hcp_mix.share_of_region_pct', appointment_month, region_name
from {{ ref('mart_hcp_mix') }}
where share_of_region_pct < 0 or share_of_region_pct > 100
union all
select 'mart_attendance.dna_rate_pct', appointment_month, region_name
from {{ ref('mart_attendance') }}
where dna_rate_pct < 0 or dna_rate_pct > 100
