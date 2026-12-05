-- 1. Admission volume per department and the share arriving at night (22:00-06:00 local).
SELECT department, total,
       round(100.0 * (h22 + h23 + h00 + h01 + h02 + h03 + h04 + h05) / nullif(total, 0), 1) AS night_share_pct,
       round(100.0 * (h07 + h08 + h09 + h10) / nullif(total, 0), 1) AS morning_peak_share_pct
FROM iceberg.gold.department_hourly_admissions
ORDER BY total DESC;

-- 2. Length-of-stay percentiles per department, exact UDAF next to percentile_approx.
SELECT department, discharged_encounters,
       round(mean_los_hours, 1) AS mean_hours, round(p50_los_hours, 1) AS p50_hours,
       round(p90_los_hours, 1) AS p90_hours, round(p90_los_hours_approx, 1) AS p90_approx_hours,
       round(100 * abs(p90_los_hours - p90_los_hours_approx) / nullif(p90_los_hours, 0), 2) AS p90_gap_pct
FROM iceberg.gold.department_los_percentiles
ORDER BY p90_los_hours DESC;
