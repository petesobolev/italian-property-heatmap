-- Fix for missing zone data in H1 periods
--
-- ALREADY APPLIED MANUALLY on 2026-11-27
-- This migration documents the fix that was applied directly via SQL queries.
--
-- Problem: OMI API returns incomplete data for H1 periods, missing B-type zones
-- (central/urban areas) causing municipal averages to appear artificially low.
--
-- Solution applied:
-- 1. Carried forward ~20,738 zone values from previous H2 periods to H1 periods
-- 2. Marked imputed zones with data_quality_score = 50
-- 3. Re-aggregated municipality values to include imputed zones
-- 4. Municipality data_quality_score reflects proportion of imputed data
--
-- Periods affected: 2018H1, 2019H1, 2021H1, 2023H1, 2024H1, 2025H1, 2026H1
-- Total municipalities with imputed data: ~8,300 period-municipality combinations

-- This is a no-op migration since the fix was already applied
SELECT 'Migration 20261127001: Missing zone data fix already applied' as status;
