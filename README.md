# BDMA Assignment 2 — Two Business Problems, Analysed With Queries
**Student:** Bhanu Pratap Singh | **Roll No.:** 075071
**Institution:** FORE School of Management, New Delhi
**Dataset:** QuickKart India Marketplace & Fulfillment Dataset (FY 2025–26, CC0 1.0 Public Domain, Seed = 2026075071)

## Folder Contents
- `Assignment2_Report_BhanuPratapSingh_075071.docx` — Complete submission report (dataset source/licence, 6-point quality checklist, zero-variance reconciliation, Problem 1 & Problem 2 framing, multi-stage MongoDB pipelines, embedded charts, verified results, business recommendations, and limitations)
- `docs/A2_Quality_Checklist_and_Reconciliation.xlsx` — Multi-tab Excel workbook with Cleaning Reconciliation, Quality Audit Trail, and Problem 1 Ranked Corridors
- `scripts/prepare_and_verify_a2.py` — Deterministic generator, cleaning/audit pipeline, and source reconciliation verifier
- `scripts/assignment2_analysis_pipelines.js` — Runnable `mongosh` script containing all reconciliation checks and Problem 1 / Problem 2 aggregation pipelines
- `data/raw/*.json` — Raw dirty collections prior to cleaning (26,502 documents)
- `data/cleaned/*.json` — Cleaned MongoDB-ready collections (25,500 documents)
- `outputs/a2_cleaning_and_reconciliation_log.csv` — 16-rule quality cleaning trail
- `outputs/assignment2_verified_outputs.json` — Verified reconciled outputs for every pipeline

## Quick Start (MongoDB Compass / mongosh)
1. **Import cleaned collections**:
   ```bash
   mongoimport --db quickkart_bdma_a2 --collection customers --file data/cleaned/customers_clean.json --jsonArray --drop
   mongoimport --db quickkart_bdma_a2 --collection sellers   --file data/cleaned/sellers_clean.json   --jsonArray --drop
   mongoimport --db quickkart_bdma_a2 --collection orders    --file data/cleaned/orders_clean.json    --jsonArray --drop
   mongoimport --db quickkart_bdma_a2 --collection shipments --file data/cleaned/shipments_clean.json --jsonArray --drop
   ```
2. **Run all reconciliation & analysis aggregation pipelines**:
   ```bash
   mongosh scripts/assignment2_analysis_pipelines.js
   ```
3. *(Optional)* **Reproduce dataset, audit logs & verified JSON from scratch**:
   ```bash
   python3 scripts/prepare_and_verify_a2.py
   ```
