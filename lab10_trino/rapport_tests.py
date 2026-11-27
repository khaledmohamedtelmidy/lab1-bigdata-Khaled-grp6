"""Affiche un test du lab 10 (requete SQL + resultat) pour les captures du rapport.

    uv run python lab10_trino/rapport_tests.py <numero>
"""
import os
import sys

import pandas as pd
import trino

pd.set_option("display.width", 160)
pd.set_option("display.max_columns", 12)
pd.set_option("display.max_colwidth", 40)

conn = trino.dbapi.connect(
    host=os.environ.get("TRINO_HOST", "trino"),
    port=int(os.environ.get("TRINO_PORT", "8080")),
    user=os.environ.get("TRINO_USER", os.environ.get("KUBERNETES_NAMESPACE", "lab")),
    catalog="lakehouse",
)


def run(statement):
    cur = conn.cursor()
    cur.execute(statement)
    rows = cur.fetchall()
    cols = [c[0] for c in cur.description] if cur.description else []
    return pd.DataFrame(rows, columns=cols)


def q(statement, title=None):
    sql = "\n".join(line[4:] if line.startswith("    ") else line
                    for line in statement.strip("\n").splitlines())
    if title:
        print(f"-- {title}")
    print("trino> " + sql.replace("\n", "\n    -> ") + ";")
    df = run(statement)
    print(df.to_string(index=False) if not df.empty else "(0 rows)")
    print()
    return df


def check(name, a, b):
    print(f"{'OK' if a == b else 'KO'}  {name} : {a} = {b}")


TESTS = {}


def test(n, title):
    def deco(f):
        TESTS[n] = (title, f)
        return f
    return deco


@test(1, "Catalogues, schemas et tables visibles par Trino")
def t1():
    q("SHOW CATALOGS")
    q("SHOW SCHEMAS FROM lakehouse")
    q("SHOW TABLES FROM lakehouse.silver")


@test(2, "Types des colonnes de silver.orders")
def t2():
    q("DESCRIBE lakehouse.silver.orders")


@test(3, "Volumetrie silver et commandes orphelines")
def t3():
    q("""
    SELECT (SELECT count(*) FROM lakehouse.silver.orders) AS orders,
           (SELECT count(*) FROM lakehouse.silver.users)  AS users""")
    q("""
    SELECT count(*) AS orphan_orders
    FROM lakehouse.silver.orders o
    LEFT JOIN lakehouse.silver.users u ON u.user_id = o.user_id
    WHERE u.user_id IS NULL""")


@test(4, "Metadonnees Iceberg de silver.orders")
def t4():
    q("""
    SELECT snapshot_id, committed_at, operation
    FROM lakehouse.silver."orders$snapshots" ORDER BY committed_at""")
    q("""
    SELECT count(*) AS files, sum(record_count) AS records
    FROM lakehouse.silver."orders$files" """)


@test(5, "Plan distribue de la jointure orders x users")
def t5():
    sql = """
    EXPLAIN (TYPE DISTRIBUTED)
    SELECT u.state, count(*) AS orders
    FROM lakehouse.silver.orders o
    JOIN lakehouse.silver.users u ON u.user_id = o.user_id
    GROUP BY u.state"""
    print("trino> " + "\n    -> ".join(l.strip() for l in sql.strip().splitlines()) + ";")
    plan = run(sql).iloc[0, 0]
    for line in plan.splitlines():
        if any(k in line for k in ("Fragment", "Join[", "RemoteSource", "Aggregate", "ScanFilter", "TableScan", "Distribution")):
            print(line.rstrip()[:110])
    print()


@test(6, "Tables gold creees par Trino")
def t6():
    q("SHOW TABLES FROM lakehouse.gold")
    q("SELECT * FROM lakehouse.gold.top_products ORDER BY units_rank")
    q("SELECT * FROM lakehouse.gold.orders_by_state_month ORDER BY units DESC LIMIT 5")


@test(7, "Validation silver -> gold")
def t7():
    s_units = q("SELECT sum(quantity) AS silver_units FROM lakehouse.silver.orders").iloc[0, 0]
    g_units = q("SELECT sum(units) AS gold_units FROM lakehouse.gold.orders_by_state_month").iloc[0, 0]
    p_units = q("SELECT sum(units) AS product_units FROM lakehouse.gold.top_products").iloc[0, 0]
    s_users = run("SELECT count(*) FROM lakehouse.silver.users").iloc[0, 0]
    g_users = run("SELECT count(*) FROM lakehouse.gold.user_activity").iloc[0, 0]
    print("-- resultat des assertions")
    check("silver_units == gold_units", s_units, g_units)
    check("silver_units == product_units", s_units, p_units)
    check("silver_users == gold_users", s_users, g_users)


@test(8, "Refresh de top_products et time travel")
def t8():
    snaps = q("""
    SELECT snapshot_id, committed_at, operation
    FROM lakehouse.gold."top_products$snapshots" ORDER BY committed_at""")
    first = snaps.iloc[0, 0]
    q(f"SELECT count(*) AS products FROM lakehouse.gold.top_products FOR VERSION AS OF {first}")
    q("SELECT count(*) AS products FROM lakehouse.gold.top_products")


@test(9, "Exercice 1 - partitionnement par mois")
def t9():
    q("""
    SELECT 'non partitionnee' AS t, count(*) AS files, sum(record_count) AS records
    FROM lakehouse.gold."orders_by_state_month$files"
    UNION ALL
    SELECT 'partitionnee', count(*), sum(record_count)
    FROM lakehouse.gold."orders_by_state_month_part$files" """)
    month = run("SELECT min(month) FROM lakehouse.gold.orders_by_state_month_part").iloc[0, 0]
    iso = pd.Timestamp(month).isoformat()
    for t in ("orders_by_state_month", "orders_by_state_month_part"):
        sql = f"EXPLAIN ANALYZE SELECT sum(units) FROM lakehouse.gold.{t} WHERE month = from_iso8601_timestamp('{iso}')"
        print("trino> " + sql + ";")
        for line in run(sql).iloc[0, 0].splitlines():
            if "Input:" in line and "rows" in line:
                print(line.strip()[:110])
        print()


@test(10, "Exercice 2 - cohortes par decennie de naissance")
def t10():
    q("SELECT * FROM lakehouse.gold.cohorts ORDER BY birth_decade")


@test(11, "Exercice 3 - MERGE et lecture de la version precedente")
def t11():
    snaps = q("""
    SELECT snapshot_id, committed_at, operation
    FROM lakehouse.gold."orders_by_state_month$snapshots" ORDER BY committed_at""")
    before = snaps.iloc[0, 0]
    q(f"""
    SELECT 'avant' AS etat, count(*) AS lignes, sum(units) AS units
    FROM lakehouse.gold.orders_by_state_month FOR VERSION AS OF {before}
    UNION ALL
    SELECT 'apres', count(*), sum(units) FROM lakehouse.gold.orders_by_state_month""")


@test(12, "Exercice 4 - optimize sur top_products")
def t12():
    q("""
    SELECT snapshot_id, committed_at, operation
    FROM lakehouse.gold."top_products$snapshots" ORDER BY committed_at""")
    q("""
    SELECT count(*) AS files, sum(record_count) AS records, sum(file_size_in_bytes) AS bytes
    FROM lakehouse.gold."top_products$files" """)


@test(13, "Star schema - volumetrie des tables")
def t13():
    q("""
    SELECT 'dim_user' AS table_name, count(*) AS row_count FROM lakehouse.gold.dim_user
    UNION ALL SELECT 'dim_product', count(*) FROM lakehouse.gold.dim_product
    UNION ALL SELECT 'dim_date', count(*) FROM lakehouse.gold.dim_date
    UNION ALL SELECT 'fact_orders', count(*) FROM lakehouse.gold.fact_orders""")


@test(14, "Star schema - requete annee x state x produit")
def t14():
    q("""
    SELECT d.year, u.state, p.product, count(*) AS orders, sum(f.quantity) AS units
    FROM lakehouse.gold.fact_orders f
    JOIN lakehouse.gold.dim_date d ON d.date_key = f.date_key
    JOIN lakehouse.gold.dim_user u ON u.user_key = f.user_key
    JOIN lakehouse.gold.dim_product p ON p.product_key = f.product_key
    GROUP BY d.year, u.state, p.product
    ORDER BY units DESC LIMIT 10""")


@test(15, "Star schema - validation")
def t15():
    so = q("SELECT count(*) AS silver_orders FROM lakehouse.silver.orders").iloc[0, 0]
    fo = q("SELECT count(*) AS fact_orders FROM lakehouse.gold.fact_orders").iloc[0, 0]
    un = q("""
    SELECT count(*) AS unmatched
    FROM lakehouse.gold.fact_orders f
    LEFT JOIN lakehouse.gold.dim_user u ON u.user_key = f.user_key
    LEFT JOIN lakehouse.gold.dim_product p ON p.product_key = f.product_key
    LEFT JOIN lakehouse.gold.dim_date d ON d.date_key = f.date_key
    WHERE u.user_key IS NULL OR p.product_key IS NULL OR d.date_key IS NULL""").iloc[0, 0]
    su = run("SELECT sum(quantity) FROM lakehouse.silver.orders").iloc[0, 0]
    fu = run("SELECT sum(quantity) FROM lakehouse.gold.fact_orders").iloc[0, 0]
    print("-- resultat des assertions")
    check("silver_orders == fact_orders", so, fo)
    check("silver_units == fact_units", su, fu)
    check("unmatched == 0", un, 0)


if __name__ == "__main__":
    n = int(sys.argv[1])
    title, fn = TESTS[n]
    print(f"===== Test {n} : {title} =====\n")
    fn()
