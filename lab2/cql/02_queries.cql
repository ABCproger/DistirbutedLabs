USE bess_monitoring;

DESCRIBE TABLES;
DESCRIBE TABLE bess_state_by_device;

SELECT ts, mode, soc, power_kw, voltage_v, temperature_c
FROM bess_state_by_device
WHERE device_id = 'BESS_003' AND date = '2026-10-29'
LIMIT 5;

SELECT ts, device_id, soc, power_kw
FROM bess_readings_by_mode
WHERE mode = 'discharge' AND date = '2026-10-29'
  AND ts >= '2026-10-29 18:00:00' AND ts < '2026-10-29 18:05:00';

SELECT device_id, energy_charged_kwh, energy_discharged_kwh, net_energy_kwh, soc_min, soc_max, equivalent_cycles
FROM bess_daily_balance
WHERE date = '2026-10-29';

SELECT device_id, readings, minutes_in_mode, avg_power_kw, max_power_kw
FROM bess_mode_analytics
WHERE mode = 'discharge';

SELECT COUNT(*) FROM bess_state_by_device WHERE device_id = 'BESS_001' AND date = '2026-10-29';
SELECT COUNT(*) FROM bess_readings_by_mode WHERE mode = 'standby' AND date = '2026-10-29';
SELECT COUNT(*) FROM bess_readings_by_mode WHERE mode = 'discharge' AND date = '2026-10-29';

SELECT avg(power_kw), max(power_kw), avg(temperature_c)
FROM bess_state_by_device
WHERE device_id = 'BESS_006' AND date = '2026-10-29';

SELECT * FROM bess_state_by_device WHERE mode = 'discharge';

SELECT COUNT(*) FROM bess_state_by_device WHERE mode = 'discharge' ALLOW FILTERING;
