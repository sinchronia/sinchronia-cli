-- SPDX-License-Identifier: Apache-2.0
SET 'execution.runtime-mode' = 'batch';
SELECT count(*) AS lake_only FROM parcel_scans$lake;
SELECT count(*) AS lake_plus_live FROM parcel_scans;
