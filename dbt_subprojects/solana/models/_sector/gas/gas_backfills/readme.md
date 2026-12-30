# Solana Gas Backfills

This directory contains backfill models for Solana vote fees. curated-data builds `gas_solana.fees` and its `tx_fees_*` tables.

## Vote Transaction Fees (`vote_fees/`) 
- Fees specifically from vote transactions
- Split into quarterly models (e.g. `gas_solana_vote_fees_2021_q1`)
- Uses dedicated vote fees macro for data generation
- Models are materialized as views to contain logic, but not rewrite data (massive data volume for minimal transformation logic benefit, i.e. static fees)
- Combined into a single view `gas_solana_vote_fees` using UNION ALL

## Usage
The `gas_solana_vote_fees` view stands alone. Performance may be questionable due to view materialization on massive data volume.

## Time Coverage
- Starts from Q4 2020
- Split into quarterly increments
- Models are pre-generated up to Q3 2024 for future data
- Current model will be updated with `current_date` as end_date
- As new quarters arrive, update the `current` model to point to the new quarter and create a prior quarter model
