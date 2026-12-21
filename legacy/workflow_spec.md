# Legacy workflow specification: Monthly Spend by Cost Center

## 1. Purpose

Each month, a finance reporting team produces a Monthly Spend by Cost Center
report and a division roll-up for budget reviews. The report combines spend
transactions from several source systems, converts them to USD with monthly
average FX rates, and maps each transaction to its department and division.

The workflow is built in Alteryx Designer and runs on an analyst's schedule. It
reads three CSV extracts and writes three CSV outputs.

## 2. Inputs

| Input | Grain | Key columns |
|---|---|---|
| `spend_transactions.csv` | One row per spend transaction, in local currency | `transaction_id`, `posting_date`, `cost_center_id`, `vendor`, `spend_category`, `currency`, `amount_local`, `status` |
| `cost_center_hierarchy.csv` | One row per cost center | `cost_center_id`, `cost_center_name`, `department`, `division`, `region`, `active_flag` |
| `fx_rates.csv` | One row per month and currency | `rate_month`, `currency`, `usd_rate` (units of USD per unit of currency) |

The extracts have a few quirks that the workflow has to deal with:

- Text fields sometimes arrive with leading or trailing spaces or mixed case.
- The same transaction can appear twice when an extract is re-run.
- Some transactions have a blank amount, a cost center missing from the
  hierarchy, or a cost center that has been retired.
- A monthly FX rate can be missing for a currency.

## 3. Workflow diagram

```mermaid
flowchart LR
    A1["1 Input Data<br/>spend_transactions"] --> A2["2 Data Cleansing<br/>trim text"]
    A2 --> A3["3 Formula<br/>standardise currency, status,<br/>category; posting_month"]
    A3 --> A4["4 Unique<br/>transaction_id"]
    A4 --> A5{"5 Filter<br/>status = Posted"}
    A5 -- True --> A6{"6 Filter<br/>amount not blank"}
    A5 -- False --> X1["not posted"]
    A6 -- False --> X2["missing amount"]
    A6 -- True --> A8
    B1["7 Input Data<br/>cost_center_hierarchy"] --> A8{"8 Join<br/>cost_center_id"}
    A8 -- L --> X3["unmapped cost center"]
    A8 -- J --> A9{"9 Filter<br/>active_flag = Y"}
    A9 -- False --> X4["inactive cost center"]
    A9 -- True --> A11
    C1["10 Input Data<br/>fx_rates"] --> A11{"11 Join<br/>posting_month + currency"}
    A11 -- L --> X5["missing FX rate"]
    A11 -- J --> A12["12 Formula<br/>amount_usd = Round(amount_local * usd_rate, 2)"]
    A12 --> A13["13 Summarize<br/>month, hierarchy, category"]
    A13 --> A14["14 Output Data<br/>monthly_spend_by_cost_center"]
    A13 --> A15["15 Summarize<br/>month, division"]
    A15 --> A16["16 Output Data<br/>division_monthly_summary"]
    X1 --> A17["17 Union"]
    X2 --> A17
    X3 --> A17
    X4 --> A17
    X5 --> A17
    A17 --> A18["18 Output Data<br/>exceptions"]
```

## 4. Tool-by-tool specification

| # | Alteryx tool | Configuration / rule | Output |
|---|---|---|---|
| 1 | Input Data | `spend_transactions.csv`, all fields as text | Raw transactions |
| 2 | Data Cleansing | Remove leading/trailing whitespace on all text fields | Trimmed transactions |
| 3 | Formula | `currency = Uppercase(Trim(currency))`; `status = Uppercase(Trim(status))`; `spend_category = TitleCase(spend_category)`; `posting_month = Left(posting_date, 7)`; `amount_local` converted to a number, blank stays null | Standardised transactions |
| 4 | Unique | Unique on `transaction_id`. Keeps the first record in stream order | One row per transaction |
| 5 | Filter | `[status] = "POSTED"` | True: posted. False: exceptions, reason `NOT_POSTED` |
| 6 | Filter | `!IsNull([amount_local])` | True: valid. False: exceptions, reason `MISSING_AMOUNT` |
| 7 | Input Data | `cost_center_hierarchy.csv` | Hierarchy |
| 8 | Join | Join on `cost_center_id` | J: matched. L: exceptions, reason `UNMAPPED_COST_CENTER` |
| 9 | Filter | `[active_flag] = "Y"` | True: active. False: exceptions, reason `INACTIVE_COST_CENTER` |
| 10 | Input Data | `fx_rates.csv` | Rates |
| 11 | Join | Join on `posting_month = rate_month` and `currency` | J: rated. L: exceptions, reason `MISSING_FX_RATE` |
| 12 | Formula | `amount_usd = Round([amount_local] * [usd_rate], 0.01)` | Transactions in USD |
| 13 | Summarize | Group by `posting_month`, `division`, `department`, `cost_center_id`, `cost_center_name`, `region`, `spend_category`; Count of `transaction_id`; Sum of `amount_usd`; Sum of `amount_usd` where `amount_usd < 0` (credits) | Monthly report |
| 14 | Output Data | `monthly_spend_by_cost_center.csv` | Report file |
| 15 | Summarize | Group by `posting_month`, `division`; Sum of `txn_count`, `amount_usd`, `credit_amount_usd`; Count Distinct of `cost_center_id` | Division roll-up |
| 16 | Output Data | `division_monthly_summary.csv` | Roll-up file |
| 17 | Union | Stack the False / L outputs from tools 5, 6, 8, 9 and 11 with `exception_reason` | Exceptions |
| 18 | Output Data | `exceptions.csv` | Exceptions file |

## 5. Outputs

| Output | Grain | Columns |
|---|---|---|
| `monthly_spend_by_cost_center.csv` | Month, cost center, spend category | `posting_month`, `division`, `department`, `cost_center_id`, `cost_center_name`, `region`, `spend_category`, `txn_count`, `amount_usd`, `credit_amount_usd` |
| `division_monthly_summary.csv` | Month, division | `posting_month`, `division`, `txn_count`, `amount_usd`, `credit_amount_usd`, `cost_center_count` |
| `exceptions.csv` | One row per rejected transaction | `transaction_id`, `posting_month`, `cost_center_id`, `currency`, `amount_local`, `exception_reason` |

## 6. Business rules to preserve

1. Only posted transactions are reported.
2. Each transaction is counted once, even if it appears twice in the extract.
3. Amounts are converted with the FX rate for the posting month and currency.
4. Amounts in USD are rounded to cents at the transaction level, before summing.
5. Credits (negative amounts) reduce the total and are also reported separately.
6. Transactions on retired or unknown cost centers are excluded from the report
   and listed as exceptions.

## 7. Known weaknesses of the legacy workflow

These came up while I was writing the spec down. I decided on each one rather than
copying it over as is.

- Order-dependent deduplication. The Unique tool keeps the first record in
  stream order. If duplicates ever differ, the kept record can change between runs.
  The migrated version uses a deterministic ordering.
- Silent drops. Rejected records only appear in the exceptions file if someone
  remembers to check it; there is no row-balance check.
- Manual scheduling and file hand-offs. Inputs and outputs are files on shared
  drives or local folders.
- Limited change history. Logic changes are hard to review without opening the
  workflow.

## 8. Reference implementation

I don't have Alteryx Designer available here, so the original .yxmd file isn't in
the repo. [`reference_pipeline.py`](reference_pipeline.py) follows the rules above
step by step in pandas, and each function is commented with the Alteryx tool it
stands in for. Its outputs are the legacy baseline I reconcile the PySpark version
against.

```bash
python legacy/reference_pipeline.py
```
