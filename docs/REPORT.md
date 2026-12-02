<h1 align="center">Data Engineering: Lab 12 Pipeline Hands On Report</h1>

<p align="center">Written By:<br>Akhnaf Fawzan Yogatrisna - 24/536720/TK/59561</p>

<p align="center">Repository: <a href="https://github.com/akhnafyooga/lab12-pipeline">https://github.com/akhnafyooga/lab12-pipeline</a></p>

## Part A: Start the Environment

I created my own repository from the lab template and opened it in GitHub Codespaces. After the setup script printed "Setup complete", `make help` listed all the shortcuts.

## Part B: Run the Pipeline by Hand

I ran `make el`, `make tables`, `make transform`, `make tables` and `make test` in that order.

**1. Which SQL line in `stg_sales.sql` does the same job as each pandas line from Practice 10?**

| Practice 10 (pandas) | Lab 12 (`stg_sales.sql`) |
|---|---|
| `to_datetime` | `try_cast(trim(order_date) as date)` |
| `fillna(0)` | `coalesce(try_cast(trim(quantity) as integer), 0)` |
| `drop_duplicates` | `qualify row_number() over (partition by order_id order by _source_file desc) = 1` |
| negative quantity | `where quantity >= 0` |

**2. `raw.sales` has 244 rows but `dw.fact_sales` has 241. Where did 3 rows go?**

Order 1011 appears twice in `raw.sales`, and the `row_number()` filter keeps one copy. Order 1241 has quantity -1 and is removed by `where quantity >= 0`. That leaves 242 rows in staging. Order 1242 has the date "not-a-date", which `try_cast` turns into NULL, and `fact_sales.sql` keeps only rows where `order_date is not null`. That leaves 241 rows (Figure 1).

![Figure 1](figures/fig1.png)
*Figure 1. Row counts of raw.sales, staging.stg_sales and dw.fact_sales, and the queries that find orders 1011, 1241 and 1242.*

**3. `make test` shows 1 warning. Which test, and why is it a warning and not an error?**

The warning is `not_null_stg_sales_order_date`, caused by order 1242. In `dbt/models/staging/schema.yml` the test has `severity: warn`. The bad date is reported, but the pipeline does not stop, because `fact_sales` already filters the row out. The result was 17 passes, 1 warning and 0 errors.

**4. How does dbt know that `stg_sales` must exist before `fact_sales`?**

`fact_sales.sql` reads from `{{ ref('stg_sales') }}`. dbt turns every `ref()` into a dependency and builds the models in that order. Figure 2 shows the lineage graph from `make docs`.

![Figure 2](figures/fig2.png)
*Figure 2. dbt lineage graph. Each arrow is a ref() or source() dependency.*

## Part C: Let Airflow Run It

**1. Find the DAG `retail_pipeline` and switch it on.** I found `retail_pipeline` in the Airflow UI and turned the toggle on.

**2. Trigger it and watch the 5 tasks in the Graph view.** I triggered the DAG and the five tasks ran in the order `check_source_files`, `extract_load`, `dbt_run`, `dbt_test`, `report`.

**3. Open the report task log.** The log shows the monthly revenue per category. Figure 6 in Part D shows the same log after the July file was added.

**4. Open the XCom of `extract_load`.** `extract_load` returned the row counts customers = 20, products = 10 and sales = 244 (Figure 3).

![Figure 3](figures/fig3.png)
*Figure 3. XCom entries of the extract_load task.*

**5. In `retail_pipeline.py`, find the schedule, the retries and the line that sets the task order.** The schedule is `schedule="@daily"` in the Asia/Jakarta timezone. `default_args` sets `retries=1` with a `retry_delay` of 20 seconds, and `dbt_test` overrides it with `retries=0`. The order is set by `loaded >> dbt_run >> dbt_test >> report()`.

## Part D: Automation in Action

**Scenario 1: new data arrives.** After `make new-day` I triggered the DAG again without changing any code. The report now shows January to July 2024 in 21 rows. July revenue is 54,150,000 for Electronics, 16,400,000 for Furniture and 10,750,000 for Accessories (Figure 6).

![Figure 6](figures/fig6.png)
*Figure 6. report task log after the July file was added.*

**Scenario 2: which task turns red, which test fails, and which task did not run?** After `make break`, `dbt_test` turned red. The failing test was the relationships test that checks `fact_sales.customer_id` against `dim_customer`, because order 1289 has customer_id 999 and that customer does not exist. The log showed 16 passes, 1 warning and 1 error. The `report` task did not run and was marked `upstream_failed` (Figure 4). This is good because the report would otherwise show revenue for a customer that does not exist.

![Figure 4](figures/fig4.png)
*Figure 4. Airflow graph of the bad-data run.*

After `make fix` the bad file was removed and the next run was green again.

**Discussion: had `dbt_run` already written the bad row into `dw.fact_sales`? How could you stop bad data before it reaches the warehouse?**

Yes. Order 1289 with customer 999 was already in `dw.fact_sales` when `dbt_test` failed (Figure 5), because `dbt run` builds the tables first and `dbt test` checks them afterwards.

![Figure 5](figures/fig5.png)
*Figure 5. Order 1289 with customer_id 999 in dw.fact_sales.*

`dbt build` runs each model together with its tests and skips the downstream models when an error-level test fails. Because the relationships test is on `fact_sales` itself, the test should be moved upstream, for example onto `stg_sales.customer_id`, so that `fact_sales` is skipped. To keep bad rows out of the warehouse completely, the files have to be checked before loading, for example in `check_source_files`.

## Part E: Exercises

I turned the four analytic queries from my Practice 10 notebook into dbt models and added one test and one task.

- `mart_sales_region_month.sql`: revenue per region per month, joining `dim_customer`.
- `mart_top5_products_per_category.sql`: products ranked inside each category with `ROW_NUMBER()` and filtered with `QUALIFY rank <= 5`.
- `mart_revenue_growth.sql`: month-over-month growth with `LAG()`.
- `mart_top_customers.sql`: customers ranked by total spending.
- `schema.yml`: `accepted_values` on `dim_product.category` (Electronics, Furniture, Accessories).
- DAG: a new task `export_monthly_revenue` after `report`, which writes `mart_monthly_revenue` to `data/export/monthly_revenue.csv`.

`make transform` built all 12 models without errors. `make test` ran 20 tests, with 19 passes, 1 warning (the same order 1242 date) and 0 errors. The export task code wrote 62 rows to `data/export/monthly_revenue.csv`. I ran these checks on my laptop with the same dbt and DuckDB versions as the Codespace. The DAG run with the new task in Airflow is still to be done in the Codespace.

## Lessons Learned

- Splitting the pipeline into tasks makes errors easier to find. In Practice 10 I had to read the whole notebook, but here the red task in Airflow showed me exactly which step failed.
- dbt works out the build order from `ref()`, so I do not have to keep track of which table comes first.
- Tests need the right severity. A warning lets the pipeline continue for a problem that is already handled, while an error stops the reports from using bad data.
- `dbt test` runs after `dbt run`, so bad data can already be in the warehouse when a test fails. Checks have to be placed earlier if the data must never be loaded.
- Adding new data needs no code change. The new July file was loaded just by putting it in `data/raw`.
