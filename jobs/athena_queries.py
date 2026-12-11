"""Step 7: save the Athena queries that answer the business questions, then run them.

    python3 /home/iceberg/jobs/athena_queries.py

The curated tables are already in the Glue Data Catalog (Spark writes them
through Glue's Iceberg REST endpoint), so Athena can query them directly.

Saved queries (Athena "named queries"), not views: Floci's Athena accepts
CREATE VIEW but does not keep the view (the next query cannot find it), and it
does not read views registered in Glue either. Floci keeps saved queries in
memory, so this script recreates them on every `docker compose up`.
"""

import time

import boto3

DATABASE = "curated"
OUTPUT = "s3://food-lake/athena-results/"

QUERIES = {
    "q1_recall_rate_by_nova": (
        "Q1: recalled FDC products per 1,000 by OFF NOVA group "
        "(NULL = not in OFF or not graded)",
        """
        SELECT nova_group,
               SUM(products) AS products,
               SUM(recalled_products) AS recalled_products,
               SUM(class_i_recalled_products) AS class_i_recalled_products,
               ROUND(SUM(recalled_products) * 1000.0 / SUM(products), 2) AS recalled_per_1000,
               ROUND(SUM(class_i_recalled_products) * 1000.0 / SUM(products), 2) AS class_i_per_1000
        FROM category_recall_rate
        GROUP BY nova_group
        ORDER BY nova_group NULLS LAST
        """,
    ),
    "q1_top_categories": (
        "Q1: FDC categories with the most recalled products per 1,000 "
        "(categories with at least 1,000 products)",
        """
        SELECT branded_food_category,
               SUM(products) AS products,
               SUM(recalled_products) AS recalled_products,
               SUM(class_i_recalled_products) AS class_i_recalled_products,
               ROUND(SUM(recalled_products) * 1000.0 / SUM(products), 2) AS recalled_per_1000
        FROM category_recall_rate
        GROUP BY branded_food_category
        HAVING SUM(products) >= 1000
        ORDER BY recalled_per_1000 DESC
        LIMIT 15
        """,
    ),
    "q2_allergen_label_check": (
        "Q2: undeclared allergens by number of recalls, and whether FDC ingredients "
        "or OFF allergen tags list them (products missing from a catalog count in neither)",
        """
        SELECT allergen,
               COUNT(DISTINCT recall_number) AS recalls,
               COUNT(DISTINCT gtin14) AS products,
               SUM(CASE WHEN in_fdc_ingredients THEN 1 ELSE 0 END) AS fdc_lists_it,
               SUM(CASE WHEN NOT in_fdc_ingredients THEN 1 ELSE 0 END) AS fdc_misses_it,
               SUM(CASE WHEN in_off_allergen_tags THEN 1 ELSE 0 END) AS off_tags_it,
               SUM(CASE WHEN NOT in_off_allergen_tags THEN 1 ELSE 0 END) AS off_misses_it
        FROM allergen_recall
        GROUP BY allergen
        ORDER BY recalls DESC
        """,
    ),
    "q2_repeat_allergen_brand_owners": (
        "Q2: FDC brand owners with more than one undeclared-allergen recall",
        """
        SELECT brand_owner,
               COUNT(DISTINCT recall_number) AS allergen_recalls,
               COUNT(DISTINCT gtin14) AS products,
               COUNT(DISTINCT allergen) AS allergens,
               MIN(recall_year) AS first_year,
               MAX(recall_year) AS last_year
        FROM allergen_recall
        WHERE brand_owner IS NOT NULL
        GROUP BY brand_owner
        HAVING COUNT(DISTINCT recall_number) > 1
        ORDER BY allergen_recalls DESC, brand_owner
        LIMIT 15
        """,
    ),
}

athena = boto3.client("athena")


def run(sql):
    """Run one Athena query and wait for it. Returns the result rows (header first)."""
    qid = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": OUTPUT},
    )["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] not in ("QUEUED", "RUNNING"):
            break
        time.sleep(0.5)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"{status['State']}: {status.get('StateChangeReason')}\n{sql}")
    rows = []
    for page in athena.get_paginator("get_query_results").paginate(QueryExecutionId=qid):
        rows += [[c.get("VarCharValue", "") for c in r["Data"]] for r in page["ResultSet"]["Rows"]]
    return rows


def saved_queries():
    """{name: NamedQuery} for every saved query."""
    ids = athena.list_named_queries()["NamedQueryIds"]
    if not ids:
        return {}
    return {q["Name"]: q for q in athena.batch_get_named_query(NamedQueryIds=ids)["NamedQueries"]}


def show(rows):
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    for r in rows:
        print("  " + "  ".join(v.ljust(w) for v, w in zip(r, widths)))


def main():
    # Replace any earlier copy, so a rerun never leaves two queries with one name.
    for name, q in saved_queries().items():
        if name in QUERIES:
            athena.delete_named_query(NamedQueryId=q["NamedQueryId"])
    for name, (description, sql) in QUERIES.items():
        athena.create_named_query(Name=name, Description=description, Database=DATABASE, QueryString=sql.strip())

    saved = saved_queries()
    for name in QUERIES:
        print(f"\n{name}: {saved[name]['Description']}")
        show(run(saved[name]["QueryString"]))


if __name__ == "__main__":
    main()
