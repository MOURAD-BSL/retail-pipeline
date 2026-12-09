# Online retail pipeline

Turns `online_retail_messy.csv` into a clean `sales` table in `retail.duckdb`.

## Run

1. Install [uv](https://docs.astral.sh/uv/).
2. Put `online_retail_messy.csv` (or `online_retail_messy.zip`) next to `pipeline.py`.
3. Run:

```
uv run pipeline.py
```

This rebuilds `retail.duckdb` and `DATA_ISSUES.md`. The raw file is only read. Each step logs rows in, rows out and why. The final log line includes a hash of the table contents, which is identical from one run to the next.

## The `sales` table

One row per cleaned invoice line. `source_row` points back to the line in the raw file. `line_type` is one of `sale`, `cancellation`, `non_product`, `stock_adjustment`, `accounting_adjustment`, `incomplete`.

## Example query

Net product revenue by month:

```sql
SELECT date_trunc('month', invoice_date) AS month,
       round(sum(line_total), 2) AS net_revenue
FROM sales
WHERE line_type IN ('sale', 'cancellation')
GROUP BY month
ORDER BY month;
```

Run it with:

```
uv run --with duckdb python -c "import duckdb; duckdb.connect('retail.duckdb').sql('''SELECT date_trunc('month', invoice_date) AS month, round(sum(line_total),2) AS net_revenue FROM sales WHERE line_type IN ('sale','cancellation') GROUP BY month ORDER BY month''').show()"
```

December 2011 is a partial month (data ends on 9 December).

## Data source

Based on "Online Retail" by Daqing Chen, UCI Machine Learning Repository, 2015, https://doi.org/10.24432/C5BW33, CC BY 4.0. The course version was reformatted and has added data-quality problems.
