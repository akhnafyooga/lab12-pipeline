# Lab 12: Data Pipeline Automation Report

**Repository:** <https://github.com/akhnafyooga/lab12-pipeline> (public)
**Basis for the analytics:** Practice 10 notebook, *Retail Sales Data Pipeline - 536720* (Kaggle)
**Stack:** DuckDB warehouse · dbt Core 1.12 + dbt-duckdb · Apache Airflow 3.4 · GitHub Codespaces

This report covers Parts B, C and D of the lab, and Part E, the homework. Every finding cites a figure, a SQL query or a log excerpt. Section 6 lists what is still unverified.

---

## 1. Pipeline overview

The Practice 10 script is split into scheduled, independently observable steps:

```
data/raw/*.csv
  ① check_source_files      Airflow @task: fail early if inputs are missing
  ② extract_load            Python → DuckDB raw.* (all columns as text)
  ③ dbt_run                 raw → staging.* (views) → dw.* (star schema + marts)
  ④ dbt_test                data-quality tests (schema.yml + singular test)
  ⑤ report                  monthly revenue printed in the task log
  ⑥ export_monthly_revenue  NEW (Part E): dw.mart_monthly_revenue → data/export/monthly_revenue.csv
```

The dbt lineage (Figure 2) shows the dependency chain. Each `raw.*` source feeds one `stg_*` view. `stg_sales` feeds both `dim_date` and `fact_sales`. `mart_monthly_revenue` depends on `fact_sales`, `dim_date` and `dim_product`. The singular test `assert_fact_amount_is_positive` hangs off `fact_sales`.

![Figure 2: dbt lineage graph](figures/fig2.png)

*Figure 2. dbt lineage graph (`make docs`, `--select source:raw+`). Green nodes are sources. Each arrow is a `ref()` or `source()` dependency that dbt uses to order the build.*

---

## 2. Part B: running the pipeline by hand

### 2.1 pandas → SQL mapping (`dbt/models/staging/stg_sales.sql`)

| Practice 10 (pandas) | Lab 12 (dbt SQL) |
|---|---|
| `pd.to_datetime(errors="coerce")` | `try_cast(trim(order_date) as date)`: unreadable dates become `NULL` |
| `pd.to_numeric(...).fillna(0)` | `coalesce(try_cast(trim(quantity) as integer), 0)` |
| `drop_duplicates(order_id)` | `qualify row_number() over (partition by order_id order by _source_file desc) = 1` |
| drop negative quantity | `where quantity >= 0` |
| `total = qty * price` | `quantity * price as total_amount` |

### 2.2 Where did 3 rows go? (244 → 242 → 241)

Figure 1 shows four queries run with `make sql`:

- `raw.sales` = **244**, `staging.stg_sales` = **242**, `dw.fact_sales` = **241**.
- Order **1011** occurs **twice** in `raw.sales`. The `row_number() … = 1` deduplication keeps one copy (−1 row).
- Order **1241** has quantity **−1**. `where quantity >= 0` removes it in staging (−1 row). That accounts for 244 → 242.
- Order **1242** is in staging but not in the fact table. Its `order_date` is `NULL` because the raw value `not-a-date` failed `try_cast`. `fact_sales.sql` applies `where order_date is not null` (−1 row), giving 242 → 241.

![Figure 1: row counts and the three removed orders](figures/fig1.png)

*Figure 1. Terminal output proving the 244 → 242 → 241 reconciliation: the duplicate order 1011, the negative-quantity order 1241, and order 1242, which has a `NULL` date and is absent from `dw.fact_sales`.*

### 2.3 The one warning in `make test`

The original run reported **PASS=17, WARN=1, ERROR=0** (18 tests). The warning is `not_null_stg_sales_order_date`, caused by order 1242. In `dbt/models/staging/schema.yml` the test is configured with `severity: warn`. The row is deliberately kept in staging for visibility and filtered out of `fact_sales`, so it is reported but does not stop the pipeline. An `error` severity would fail `dbt_test` and block the report for a row that the model already handles.

### 2.4 How dbt knows the build order

`fact_sales.sql` never names a build order. It reads `from {{ ref('stg_sales') }}`. During parsing, dbt turns every `ref()`/`source()` into an edge in a DAG (Figure 2) and builds the models in topological order, so `stg_sales` always exists before `fact_sales`.

---

## 3. Part C: Airflow runs it

`dags/retail_pipeline.py` defines DAG **`retail_pipeline`**:

- **Schedule:** `schedule="@daily"` (cron `0 0 * * *`), `start_date` 2026-01-01 in **Asia/Jakarta**, `catchup=False`.
- **Retries:** `default_args` sets `retries=1` with `retry_delay=20s`. `dbt_test` overrides this with `retries=0`, because a failed data test will not fix itself on a retry.
- **Order:** `loaded >> dbt_run >> dbt_test >> report()`. The first link, `check_source_files → extract_load`, comes from passing one task's return value into the next, which is a TaskFlow data dependency.

`extract_load` returns its row counts, and Airflow stores them as XComs (Figure 3): `customers = 20`, `products = 10`, `sales = 244`. They appear both as separate keys and together in `return_value`.

![Figure 3: XCom entries of extract_load](figures/fig3.png)

*Figure 3. The four XCom entries pushed by `extract_load`, matching the row counts of the three raw tables.*

---

## 4. Part D: automation in action

### 4.1 Scenario 1: new data arrives (July 2024)

After `make new-day` copied `sales_2024_07.csv` into `data/raw/`, the DAG was triggered again with **no code change**. The `report` log (Figure 6) now covers **January–July 2024**: **21 rows** (7 months × 3 categories). July shows **Electronics 54,150,000**, **Furniture 16,400,000** and **Accessories 10,750,000**, for a total of 81,300,000. `extract_load` globs `sales_*.csv`, so any new file is picked up automatically.

![Figure 6: report log including July 2024](figures/fig6.png)

*Figure 6. Successful `report` task log after Scenario 1: monthly revenue by category for 2024-01 to 2024-07 (21 rows).*

### 4.2 Scenario 2: bad data arrives (customer 999)

`make break` added `sales_2024_08_orphan.csv`, in which order **1289** (2024-08-03) references `customer_id = 999`, a customer that does not exist. In the triggered run (Figure 4), `check_source_files`, `extract_load` and `dbt_run` **succeeded**, `dbt_test` **failed**, and `report` was marked **`upstream_failed`**, so it never ran. The test log reported **PASS=16, WARN=1, ERROR=1**. The error came from `relationships_fact_sales_customer_id__customer_id__ref_dim_customer_`, which compares `fact_sales.customer_id` with `dim_customer.customer_id`.

This is the intended behaviour. A report built on an orphaned key would silently understate or misattribute revenue by customer and region. Because `dbt_test` has `retries=0`, the failure surfaced immediately and was not retried.

![Figure 4: dbt_test failed, report upstream_failed](figures/fig4.png)

*Figure 4. Airflow graph for the bad-data run: the first three tasks succeed, `dbt_test` fails, and `report` is `upstream_failed`.*

### 4.3 Discussion: was the bad row already in the warehouse?

**Yes.** Figure 5 shows order 1289 with `customer_id = 999` sitting in `dw.fact_sales` when it was investigated. `dbt run` builds the models and `dbt test` runs afterwards, so the tests check data that has already been materialised. Airflow only stopped the downstream consumers (`report`). It did not stop the write.

![Figure 5: the orphan row already in dw.fact_sales](figures/fig5.png)

*Figure 5. Query against `dw.fact_sales`: order 1289, date 2024-08-03, customer 999 was already loaded when `dbt_test` failed.*

**How to stop it earlier:**

1. **`dbt build`** runs models and their tests together in DAG order. When an **error-severity test fails on an upstream model**, dbt skips the downstream models that depend on it. The relationship test here lives on `fact_sales` itself, so `dbt build` alone would still write `fact_sales` but would skip the marts built from it.
2. To keep the orphan out of `fact_sales`, **move the validation upstream**. For example, put a `relationships` test on `stg_sales.customer_id → stg_customers.customer_id` with `severity: error` and run `dbt build`. `fact_sales` is then skipped when the test fails. Alternatively, add an inner join to `dim_customer` (or a quarantine model) so that `fact_sales` only accepts valid keys.
3. To keep bad records out of the **warehouse entirely**, including `raw.*`, validate **before loading**. For example, add a check in `check_source_files`/`extract_load` that rejects or quarantines rows whose `customer_id` is not in `customers.csv`.

After `make fix`, the bad file was removed from `data/raw`. A copy was also moved to `/tmp` so the July scenario could run green again.

---

## 5. Part E: Practice 10 analytics inside the pipeline

### 5.1 What was implemented

| # | File | What it does |
|---|---|---|
| 1 | `dbt/models/marts/mart_sales_region_month.sql` | Orders, units and revenue per **month × region**. `fact_sales` is joined to `dim_customer` (region) and `dim_date` (`ym`). |
| 2 | `dbt/models/marts/mart_top5_products_per_category.sql` | Product totals ranked within each category using `ROW_NUMBER() OVER (PARTITION BY category ORDER BY units_sold DESC, revenue DESC, product_id)`, filtered with `QUALIFY category_rank <= 5`. |
| 3 | `dbt/models/marts/mart_revenue_growth.sql` | Monthly revenue over a gap-free month series (`generate_series`, missing months = 0), then `LAG(revenue)` and `growth_pct = 100 × (rev − prev) / NULLIF(prev, 0)`. |
| 4 | `dbt/models/marts/mart_top_customers.sql` | Total spending and order count per customer, ranked with `DENSE_RANK() OVER (ORDER BY total_spending DESC)`. |
| 5 | `dbt/models/marts/schema.yml` | New tests on `dim_product.category`: `not_null` and **`accepted_values: ['Electronics', 'Furniture', 'Accessories']`**. |
| 6 | `dags/retail_pipeline.py` | New task **`export_monthly_revenue`** after `report`. It runs `COPY (SELECT * FROM dw.mart_monthly_revenue …) TO 'data/export/monthly_revenue.csv' (HEADER)` and returns the file path as an XCom. The pipeline becomes `… >> report() >> export_monthly_revenue()`. |

Supporting changes: `data/export/` is git-ignored because it is generated output, and `make reset` also removes it.

The four SQL models are direct ports of Practice 10 sections 5–8. The ranking rules, gap-filled month series, `NULLIF` guard and `DENSE_RANK` are the same. The table names are adapted to the dbt `ref()`s. Like the rest of the marts, they inherit `+materialized: table` in schema `dw` from `dbt_project.yml`.

### 5.2 Verification results

Inputs at verification time: `data/raw/` contained `customers.csv`, `products.csv`, `sales_2024_h1.csv` and `sales_2024_07.csv`, with no orphan file. This is the July state of Scenario 1. Loading gave `raw.sales` = 289, `stg_sales` = 287 and `fact_sales` = 286.

**`dbt run`**: `Found 12 models, 20 data tests, 3 sources`. All 12 models were built: `PASS=12 WARN=0 ERROR=0`. The five marts, including the four new ones, were materialised as tables in `dw`.

**`dbt test`**: `PASS=19 WARN=1 ERROR=0 TOTAL=20`. The two extra tests compared with the original 18 are `accepted_values_dim_product_category__Electronics__Furniture__Accessories` (PASS) and `not_null_dim_product_category` (PASS). The only warning is still `not_null_stg_sales_order_date`, from order 1242.

**Negative check of the new test.** On a scratch copy of the warehouse, one product's category was changed to `Toys`. `dbt test --select dim_product` then reported `FAIL 1 accepted_values_dim_product_category…`, which confirms the test catches an unexpected category.

**Results of the new marts (Jan–Jul 2024):**

*Month-over-month growth (`mart_revenue_growth`)*

| Month | Revenue | Previous | Growth % |
|---|---:|---:|---:|
| 2024-01 | 78,750,000 | – | – |
| 2024-02 | 181,150,000 | 78,750,000 | +130.03 |
| 2024-03 | 131,650,000 | 181,150,000 | −27.33 |
| 2024-04 | 83,950,000 | 131,650,000 | −36.23 |
| 2024-05 | 109,550,000 | 83,950,000 | +30.49 |
| 2024-06 | 130,550,000 | 109,550,000 | +19.17 |
| 2024-07 | 81,300,000 | 130,550,000 | −37.73 |

July's 81,300,000 equals the sum of the three July category figures in Figure 6, so the new mart agrees with the existing report.

*Top products per category (`mart_top5_products_per_category`, ranked by units)*

| Category | #1 | #2 | #3 | #4 |
|---|---|---|---|---|
| Electronics | Phone (104 u, 364.0M) | Headphones (88 u, 22.0M) | Laptop (25 u, 187.5M) | Monitor (20 u, 42.0M) |
| Furniture | Chair (67 u, 93.8M) | Table (24 u, 28.8M) | Bookshelf (6 u, 5.4M) | – |
| Accessories | Mouse (72 u, 10.8M) | Backpack (60 u, 21.0M) | Keyboard (54 u, 21.6M) | – |

The mart has 10 rows, because every category has fewer than five products (as in Practice 10). Units and revenue tell different stories: Mouse leads Accessories on units but brings in the least revenue in that category, and Laptop ranks 3rd on units but 2nd on revenue in Electronics.

*Sales by region and month (`mart_sales_region_month`)*: 34 rows covering 7 months and 5 regions. The top region changes from month to month: Sumatera (Jan, Apr), Kalimantan (Feb, Mar, May) and Papua (Jun, Jul). Over the whole period Papua leads with 197,950,000, followed by Kalimantan (177,450,000), Sulawesi (176,750,000), Sumatera (156,350,000) and Jawa (88,400,000). In July, Papua led with 37,500,000 from 15 orders.

*Top customers (`mart_top_customers`)*: 20 customers are ranked. The top five are Nanda Pratama (Papua, 65,900,000, 19 orders), Budi Santoso (Kalimantan, 64,200,000), Sinta Dewi (Sulawesi, 57,550,000), Putri Ayu (Papua, 55,650,000) and Fajar Nugroho (Sulawesi, 50,600,000).

**Reconciliation:** `fact_sales`, `mart_sales_region_month`, `mart_top_customers` and `mart_monthly_revenue` all total **796,900,000**, so no rows are lost or double-counted by the joins. This repeats the Practice 10 section 9 revenue check.

**New DAG task**: the DAG file compiles. The `export_monthly_revenue` function body was executed against the warehouse and printed `Wrote 62 rows to …/data/export/monthly_revenue.csv`. The CSV has a header (`ym,category,product_name,units_sold,revenue`) and 62 data rows, one per month × category × product, 9 of which are July. During this check, an earlier draft that used the DuckDB relation API failed under DuckDB 2.0 (`Relations no longer have fetchone()`). It was rewritten to use `COPY … TO`, which works.

### 5.3 How the verification was run

The Codespace could not be driven from this machine. The GitHub CLI token lacks the `codespace` scope, and Airflow 3.4 does not run natively on Windows. The dbt steps were therefore run locally with the project's pinned versions: dbt-core 1.12.8, dbt-duckdb 1.11.1 and DuckDB 2.0.0, on Python 3.14. The commands were the same ones `make el transform test` issues (`python scripts/extract_load.py`, `dbt run --profiles-dir .`, `dbt test --profiles-dir .`). One caveat: dbt's optional experimental parser could not be built on Python 3.14 and was left out, which does not affect `run`/`test` results.

---

## 6. Still to verify in the Codespace

| Item | Status | How to close it |
|---|---|---|
| `make transform test` inside the Codespace | **Not yet run there** (verified locally with the same versions) | `git pull`, then `make el transform test`; screenshot the `Done. PASS=19 WARN=1 ERROR=0 TOTAL=20` line |
| DAG triggered with the new task | **Not yet run** | `make airflow` → trigger `retail_pipeline`; screenshot the Graph with 6 green tasks and the `export_monthly_revenue` log (`Wrote 62 rows …`) |
| `data/export/monthly_revenue.csv` produced by Airflow | **Not yet run** (produced locally by the same function) | `head data/export/monthly_revenue.csv` in the Codespace |
| Updated lineage graph showing the 4 new marts | Optional | `make docs` → port 8081 |
| Part E pushed to GitHub | **Pending** | The changes are in the local working tree; commit and push so the Codespace and the submitted link include them |

Suggested captions for the new screenshots: *Figure 7, `dbt test` summary with the new `accepted_values` test*; *Figure 8, Airflow graph with six successful tasks, including `export_monthly_revenue`*; *Figure 9, `export_monthly_revenue` task log and the exported CSV.*
