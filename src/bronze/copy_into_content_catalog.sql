-- Databricks notebook source
-- Phase 2: batch reference data with COPY INTO (idempotent: re-running loads nothing new).
-- Optional enrichment: replace/add a public catalog file (e.g., MovieLens movies.csv) in the
-- same folder. Check that dataset's licence and do not commit raw files to the repo.

-- COMMAND ----------
CREATE TABLE IF NOT EXISTS streamscope.bronze.content_catalog;

-- COMMAND ----------
COPY INTO streamscope.bronze.content_catalog
FROM '/Volumes/streamscope/landing/raw/content_catalog/'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');
