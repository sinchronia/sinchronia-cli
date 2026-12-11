-- SPDX-License-Identifier: Apache-2.0
SET 'execution.runtime-mode' = 'batch';
SELECT count(*) AS lake_only FROM sensor_readings$lake;
SELECT count(*) AS lake_plus_live FROM sensor_readings;
