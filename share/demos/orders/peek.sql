-- SPDX-License-Identifier: Apache-2.0
SET 'execution.runtime-mode' = 'batch';
SELECT sum(total_price) AS lake_only FROM datalake_enriched_orders$lake;
SELECT sum(total_price) AS lake_plus_live FROM datalake_enriched_orders;
