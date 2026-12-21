# Reconciliation report

Legacy outputs: `outputs/legacy/` (pandas version of the Alteryx workflow).  
Migrated outputs: `outputs/fabric/` (PySpark bronze/silver/gold pipeline).

| Table | Legacy rows | Migrated rows | schema | row_count | unique_keys | keys | values | control_totals | Result |
|---|---:|---:|---|---|---|---|---|---|---|
| monthly_spend_by_cost_center | 2063 | 2063 | pass | pass | pass | pass | pass | pass | PASS |
| division_monthly_summary | 48 | 48 | pass | pass | pass | pass | pass | pass | PASS |
| exceptions | 2495 | 2495 | pass | pass | pass | pass | pass | pass | PASS |

- `monthly_spend_by_cost_center` total amount_usd: legacy 105902271.79, migrated 105902271.79
- `division_monthly_summary` total amount_usd: legacy 105902271.79, migrated 105902271.79

**Overall: PASS**
