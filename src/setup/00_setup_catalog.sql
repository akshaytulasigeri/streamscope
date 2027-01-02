-- Databricks notebook source
-- Phase 1: catalog, schemas and landing volume.
-- If CREATE CATALOG fails (storage not configured), use your default catalog instead,
-- change CATALOG in src/common/config.py, and replace `streamscope` in the SQL files.

-- COMMAND ----------
CREATE CATALOG IF NOT EXISTS streamscope;

-- COMMAND ----------
CREATE SCHEMA IF NOT EXISTS streamscope.landing;
CREATE SCHEMA IF NOT EXISTS streamscope.bronze;
CREATE SCHEMA IF NOT EXISTS streamscope.silver;
CREATE SCHEMA IF NOT EXISTS streamscope.gold;

-- COMMAND ----------
CREATE VOLUME IF NOT EXISTS streamscope.landing.raw;
CREATE VOLUME IF NOT EXISTS streamscope.landing._schemas;
CREATE VOLUME IF NOT EXISTS streamscope.landing._checkpoints;
