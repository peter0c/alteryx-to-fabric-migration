# Migration notes: Alteryx workflows to Fabric notebooks

These are my working notes for moving a set of Alteryx workflows to Fabric notebooks. I wrote them while doing the monthly spend report in this repo, so some of it is specific to that kind of workflow, but most of it carries over.

The basic rule I kept coming back to: get the new version to match the old one first. Improvements like extra checks or new columns come after, as separate changes that someone signs off on.

## Order of work

```mermaid
flowchart LR
    P0["Inventory"] --> P1["Score and<br/>group in waves"]
    P1 --> P2["Set up lakehouse,<br/>naming, checks"]
    P2 --> P3["Rebuild and<br/>reconcile"]
    P3 --> P4["Parallel run"]
    P4 --> P5["Cutover"]
    P5 --> P6["Retire legacy"]
    P3 -. next wave .-> P3
```

Start with an inventory, score it, and pick a small pilot. Then set up the lakehouse layout, naming and reconciliation checks once, so each workflow after that follows the same pattern. Each workflow gets rebuilt, reconciled, run in parallel with the old one, cut over, and then the old one gets switched off.

## Inventory and scoring

For every workflow I record the owner, schedule, inputs, outputs, who consumes the output, rough size, data sensitivity, and how complicated it is (tool count, macros, scripts, manual steps before or after). Dependencies matter a lot: upstream workflows, shared macros, and file drops that something else waits on. I also note known bugs and whether only one person understands it.

The inventory sheet is [`workflow_inventory_template.csv`](workflow_inventory_template.csv).

To score, rate each factor from 1 to 5:

| Factor | Weight | Notes |
|---|---|---|
| Business criticality | 3 | 5 means it feeds close, forecast or external reporting |
| Complexity (inverted) | 2 | Use 6 minus the complexity score, so simpler scores higher |
| Dependencies (inverted) | 1 | Use 6 minus the dependency score |
| Pain today | 2 | Failures, manual fixes, performance |
| Data readiness | 2 | 5 means the sources are already in the lakehouse |

`priority = 3*criticality + 2*(6 - complexity) + (6 - dependencies) + 2*pain + 2*readiness`

The weights are a starting point. Change them if the business cares more about something else.

For waves, the pilot should be one to three workflows with an owner who wants to help and not too much complexity. After that, do the standard ones whose sources are already in the lakehouse, then the ones with macros and multiple sources, and leave the critical or tightly coupled ones for last, when the process is settled.

Before migrating anything, check whether it's still used. Retiring a dead workflow is cheaper than moving it.

## One workflow, start to finish

1. Write down the legacy logic tool by tool, with the business rules and quirks. [`legacy/workflow_spec.md`](../legacy/workflow_spec.md) is what that looks like for the spend report.
2. Save the legacy outputs for several past periods, including a period end and any period with known data problems.
3. Map the tools to layers. Inputs go to bronze, cleansing, joins, filters and formulas to silver, and summaries and outputs to gold.
4. Rebuild in PySpark and write down any intentional difference, like the deterministic dedupe in this repo.
5. Reconcile against the saved legacy outputs.
6. Review the code and the reconciliation with the workflow owner and the business owner.
7. Parallel run, cutover, retire.

Common tool mappings:

| Alteryx | PySpark |
|---|---|
| Input Data | `spark.read` from lakehouse Files or tables |
| Data Cleansing | `trim`, `regexp_replace` |
| Select | `select`, `withColumnRenamed`, `cast` |
| Filter | `filter`, keeping the False side for exceptions |
| Formula | `withColumn` |
| Join | `join` (inner, left, anti) |
| Union | `unionByName` |
| Unique | `row_number()` window with an explicit order |
| Summarize | `groupBy().agg()` |
| Multi-Row Formula | window functions (`lag`, running sums) |
| Output Data | Delta table write |

## Parity

I compare at several levels, because matching totals alone can hide offsetting errors:

- Schema: column names, order and types.
- Row counts per output and per period.
- Keys: nothing missing on either side, and keys unique at the output grain.
- Values: every column on matched keys. Text and counts exact, money to the cent unless a tolerance is agreed.
- Control totals by month, division or whatever the business looks at.
- Row balance: input rows = reported rows + duplicates removed + exceptions.
- Exceptions: counts by reason.

[`src/reconcile.py`](../src/reconcile.py) and [`tests/test_parity.py`](../tests/test_parity.py) do these checks for the spend report.

Test on several past periods, including quarter or year end, periods with late files or missing reference data, and edge cases like credits and new cost centers.

When something doesn't match, I figure out which side is wrong. If it's the new pipeline, fix it and rerun. If it's the old workflow, log it and let the business owner decide which result is right. If it's an intentional change, document it and get sign-off. If none of those, it's usually input timing, so check that both sides read the same snapshot.

Every difference goes in a differences log with the workflow, period, check, both values, cause, decision, approver and close date.

## Parallel run and cutover

During the parallel run both versions read the same input snapshot each cycle, and reconciliation runs after each one. I'd want a few clean cycles in a row, including a period close if the report is used for close. The legacy output stays official until cutover.

Before cutover:

- [ ] Parity passed on past periods and every parallel-run cycle
- [ ] Differences closed or signed off
- [ ] Business owner signed off
- [ ] Downstream consumers know the switch date
- [ ] Production schedule and access set up
- [ ] Monitoring in place for failures, row counts and exception volume
- [ ] Support owner and runbook ready
- [ ] Rollback plan agreed

At cutover, freeze changes to the old workflow, run a final reconciliation, point consumers at the new output, and disable the old schedule. Keep the old workflow recoverable until hypercare is over. Rolling back means turning the old schedule back on and pointing consumers back, so decide ahead of time what triggers that.

After cutover, watch each run for the hypercare window, confirm consumers got what they expected, archive the old workflow, and write down what I'd do differently next time.

## Who does what

R = responsible, A = accountable, C = consulted, I = informed.

| Activity | Sponsor | Migration lead | Business owner | Workflow owner | Data engineer | Platform admin | QA / controls | Consumers | Support |
|---|---|---|---|---|---|---|---|---|---|
| Approve scope and waves | A | R | C | I | C | C | I | I | I |
| Build the inventory | I | A | C | R | C | I | I | C | I |
| Document legacy logic | I | A | C | R | C | I | I | I | I |
| Platform setup and standards | I | C | I | I | C | A/R | I | I | C |
| Rebuild in Fabric | I | A | I | C | R | C | I | I | I |
| Parity testing | I | A | C | C | R | I | C | I | I |
| Sign off parity and differences | I | C | A/R | C | C | I | C | I | I |
| Parallel run | I | A | C | R | R | I | C | I | I |
| Cutover decision | A | R | C | C | C | C | C | I | I |
| Switch consumers | I | A | C | I | C | I | I | R | C |
| Retire legacy workflow | I | A | C | R | I | C | I | I | C |
| Hypercare | I | A | I | C | C | C | I | I | R |

## Risks

| Risk | What I do about it |
|---|---|
| Legacy logic isn't documented, or doesn't do what people think | Tool-by-tool spec reviewed by the owner; parity on past periods |
| Hidden rules in macros, scripts or manual steps | Capture macros and manual steps in the inventory; walk through with the owner before building |
| Differences from rounding, ordering or types | Decimal types, agreed tolerances, explicit ordering, compare to the cent |
| The legacy output was already wrong | Log it; business owner decides the correct result; fix as an approved change |
| Sources aren't in the lakehouse yet, or look different there | Score data readiness; land sources in bronze before the wave starts |
| Consumers depend on file formats or locations | Find consumers early and agree the output format |
| Owners aren't available for review | Book review time per wave and name backups |
| Only one person knows the old workflow | Document and pair during migration; hand over to support |
| Improvement requests grow the scope | Match first, improve later; keep a change log |
| Sensitive data in dev or test | Use masked or generated data outside production; control access per environment |
| Both outputs used after cutover | Turn off the old schedule at cutover and say which output is official |
| Performance limits on the new platform | Test with realistic volumes before cutover; watch run times |

## Done means

- [ ] Legacy logic documented and reviewed by its owner
- [ ] New pipeline in version control and reviewed
- [ ] Tests, including parity tests, pass
- [ ] Reconciliation passes for the agreed past periods
- [ ] Parallel run finished with the agreed clean cycles
- [ ] Differences resolved or signed off
- [ ] Business owner sign-off recorded
- [ ] Consumers switched and confirmed
- [ ] Monitoring, runbook and support owner in place
- [ ] Old schedule disabled and workflow archived
