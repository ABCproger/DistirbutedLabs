USE bess_monitoring;

INSERT INTO bess_state_by_device (device_id, date, ts, mode, soc, power_kw, voltage_v, current_a, temperature_c, grid_frequency)
VALUES ('BESS_001', '2026-10-28', '2026-10-28 18:00:00+0000', 'discharge', 82.5, 1650.0, 812.4, 2031.0, 24.1, 49.982);

INSERT INTO bess_state_by_device (device_id, date, ts, mode, soc, power_kw, voltage_v, current_a, temperature_c, grid_frequency)
VALUES ('BESS_001', '2026-10-28', '2026-10-28 18:01:00+0000', 'discharge', 81.9, 1642.3, 811.8, 2023.0, 24.3, 49.987);

INSERT INTO bess_readings_by_mode (mode, date, ts, device_id, power_kw, soc, temperature_c)
VALUES ('discharge', '2026-10-28', '2026-10-28 18:00:00+0000', 'BESS_001', 1650.0, 82.5, 24.1);

BEGIN UNLOGGED BATCH
  INSERT INTO bess_state_by_device (device_id, date, ts, mode, soc, power_kw, voltage_v, current_a, temperature_c, grid_frequency)
  VALUES ('BESS_006', '2026-10-28', '2026-10-28 02:00:00+0000', 'charge', 21.4, -3600.0, 768.2, -4686.0, 19.6, 50.021);
  INSERT INTO bess_state_by_device (device_id, date, ts, mode, soc, power_kw, voltage_v, current_a, temperature_c, grid_frequency)
  VALUES ('BESS_006', '2026-10-28', '2026-10-28 02:01:00+0000', 'charge', 22.1, -3612.5, 769.0, -4697.0, 19.8, 50.017);
  INSERT INTO bess_state_by_device (device_id, date, ts, mode, soc, power_kw, voltage_v, current_a, temperature_c, grid_frequency)
  VALUES ('BESS_006', '2026-10-28', '2026-10-28 02:02:00+0000', 'charge', 22.8, -3598.7, 769.7, -4675.0, 20.0, 50.012);
  INSERT INTO bess_state_by_device (device_id, date, ts, mode, soc, power_kw, voltage_v, current_a, temperature_c, grid_frequency)
  VALUES ('BESS_006', '2026-10-28', '2026-10-28 02:03:00+0000', 'standby', 23.0, 0.0, 770.1, 0.0, 19.9, 50.004);
APPLY BATCH;

SELECT ts, mode, soc, power_kw, temperature_c FROM bess_state_by_device
WHERE device_id = 'BESS_001' AND date = '2026-10-28';

SELECT ts, mode, soc, power_kw, temperature_c FROM bess_state_by_device
WHERE device_id = 'BESS_006' AND date = '2026-10-28';

SELECT ts, device_id, power_kw, soc FROM bess_readings_by_mode
WHERE mode = 'discharge' AND date = '2026-10-28';
