-- SPDX-License-Identifier: Apache-2.0
SET 'execution.runtime-mode' = 'batch';
SELECT count(*) AS lake_only FROM __NAME___events$lake;
SELECT count(*) AS lake_plus_live FROM __NAME___events;
