# Databricks notebook source
# Phase 1: generate synthetic data straight into the landing Volume.
# Needs the repo available in the workspace (Git folder) or paste generate.py into a cell.

# COMMAND ----------
import sys

# Adjust to the location of your Git folder in the workspace:
sys.path.append("/Workspace/Users/akshayt55555@gmail.com/streamscope")

from data_generator.generate import main

# Batches 1-3 have the original schema; batches 4-5 add the `device_os` column (schema drift).
# Start with a modest row count to stay inside the Free Edition daily quota.
summary = main(["--out", "/Volumes/streamscope/landing/raw",
                "--batches", "5", "--rows", "200000", "--drift-from", "4"])
print(summary)

# COMMAND ----------
# Quick check
display(dbutils.fs.ls("/Volumes/streamscope/landing/raw/viewing_events"))
