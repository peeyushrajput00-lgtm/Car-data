"""Build per-model UK reliability aggregates from the DVSA anonymised MOT data.

Source: DVSA "Anonymised MOT tests and results" (Open Government Licence v3.0).
Input : extracted CSV folders under $MOT_DIR  (results_YYYY/, items_YYYY/, lookup/)
Output: small CSV/JSON files under $OUT_DIR, safe to commit.
"""
import duckdb, glob, json, os, sys, time

D = os.environ.get("MOT_DIR", "work")
OUT = os.environ.get("OUT_DIR", "data/uk")
MIN_MODEL = int(os.environ.get("MIN_MODEL_TESTS", "2000"))   # NT tests in latest year
MIN_CELL = int(os.environ.get("MIN_CELL_TESTS", "100"))      # tests per model/year cell
MIN_ADV = int(os.environ.get("MIN_ADV_VEHICLES", "200"))
MEM = os.environ.get("DUCK_MEM", "11GB")
os.makedirs(OUT, exist_ok=True)
T0 = time.time()


def log(*a):
    print(f"[{time.time() - T0:7.0f}s]", *a, flush=True)


con = duckdb.connect(os.path.join(D, "mot.duckdb"))
con.execute(f"SET memory_limit='{MEM}'")
con.execute(f"SET temp_directory='{os.path.join(D, 'tmp')}'")
con.execute("SET preserve_insertion_order=false")
q = con.execute


def files_with(folder, needles):
    out = []
    for f in sorted(glob.glob(os.path.join(D, folder, "**", "*"), recursive=True)):
        if not os.path.isfile(f) or os.path.basename(f).startswith("."):
            continue
        try:
            with open(f, "r", errors="replace") as fh:
                head = fh.readline().lower()
        except OSError:
            continue
        if all(n in head for n in needles):
            out.append(f)
    return out


def sql_list(fs):
    return "[" + ",".join("'" + f.replace("'", "''") + "'" for f in fs) + "]"


years = sorted({int(os.path.basename(p).split("_")[1]) for p in glob.glob(os.path.join(D, "results_*"))})
log("years found:", years)
meta = {"source": "DVSA anonymised MOT tests and results (Open Government Licence v3.0)",
        "years": {}, "min_model_tests": MIN_MODEL, "min_cell_tests": MIN_CELL}

q("""CREATE OR REPLACE TABLE tests(test_id BIGINT, vehicle_id BIGINT, test_date DATE, test_type VARCHAR,
     test_result VARCHAR, mileage DOUBLE, postcode_area VARCHAR, make VARCHAR, model VARCHAR,
     fuel_type VARCHAR, cc INTEGER, first_use_date DATE)""")
q("CREATE OR REPLACE TABLE items(test_id BIGINT, rfr_id INTEGER, t VARCHAR, d BOOLEAN)")

good_years = []
for y in years:
    rf = files_with(f"results_{y}", ["test_id", "vehicle_id", "test_result"])
    itf = files_with(f"items_{y}", ["test_id", "rfr_id"])
    log(y, "result files:", len(rf), "item files:", len(itf))
    if not rf or not itf:
        log(y, "SKIPPED: files with the expected header were not found")
        meta["years"][y] = {"usable": False}
        continue
    q(f"""CREATE OR REPLACE TEMP TABLE ty AS
          SELECT test_id, any_value(vehicle_id) vehicle_id, any_value(test_date) test_date,
                 any_value(test_type) test_type, any_value(test_result) test_result,
                 any_value(mileage) mileage, any_value(postcode_area) postcode_area,
                 any_value(make) make, any_value(model) model, any_value(fuel_type) fuel_type,
                 any_value(cc) cc, min(first_use_date) first_use_date, count(*) c
          FROM (SELECT TRY_CAST(test_id AS BIGINT) test_id, TRY_CAST(vehicle_id AS BIGINT) vehicle_id,
                       TRY_CAST(test_date AS DATE) test_date, test_type, test_result,
                       TRY_CAST(test_mileage AS DOUBLE) mileage, postcode_area,
                       upper(trim(make)) make, upper(trim(model)) model, fuel_type,
                       TRY_CAST(TRY_CAST(cylinder_capacity AS DOUBLE) AS INTEGER) cc,
                       TRY_CAST(first_use_date AS DATE) first_use_date
                FROM read_csv({sql_list(rf)}, header=true, all_varchar=true, union_by_name=true,
                              ignore_errors=true)
                WHERE TRY_CAST(test_class_id AS INTEGER) = 4)
          WHERE test_id IS NOT NULL AND vehicle_id IS NOT NULL AND test_date IS NOT NULL
          GROUP BY test_id""")
    raw, uniq = q("SELECT sum(c), count(*) FROM ty").fetchone()
    q("INSERT INTO tests SELECT * EXCLUDE (c) FROM ty")
    log(y, "class 4 result rows:", raw, "unique tests:", uniq)
    q(f"""INSERT INTO items
          SELECT DISTINCT test_id, rfr_id, t, d FROM (
            SELECT TRY_CAST(test_id AS BIGINT) test_id, TRY_CAST(rfr_id AS INTEGER) rfr_id,
                   upper(trim(rfr_type_code)) t, coalesce(upper(trim(dangerous_mark)) = 'D', false) d
            FROM read_csv({sql_list(itf)}, header=true, all_varchar=true, union_by_name=true,
                          ignore_errors=true))
          WHERE test_id IN (SELECT test_id FROM ty) AND rfr_id IS NOT NULL""")
    ni = q("SELECT count(*) FROM items").fetchone()[0]
    log(y, "distinct defect rows so far:", ni)
    meta["years"][y] = {"usable": True, "class4_result_rows": raw, "class4_unique_tests": uniq}
    good_years.append(y)
    q("DROP TABLE ty")

if not good_years:
    log("no usable year; stopping")
    json.dump(meta, open(os.path.join(OUT, "meta.json"), "w"), indent=1)
    sys.exit(1)
Y1 = max(good_years)
Y0 = Y1 - 1 if (Y1 - 1) in good_years else None
meta["latest_year"], meta["previous_year"] = Y1, Y0

# ---------- defect lookup (class 4) ----------
lk = os.path.join(D, "lookup")
grp_f = glob.glob(os.path.join(lk, "**", "item_group.csv"), recursive=True)[0]
det_f = glob.glob(os.path.join(lk, "**", "item_detail.csv"), recursive=True)[0]
RD = "delim='|', header=true, all_varchar=true, quote='', escape='', ignore_errors=true"
q(f"""CREATE OR REPLACE TABLE grp AS
      SELECT TRY_CAST(test_item_id AS INTEGER) id, TRY_CAST(parent_id AS INTEGER) pid,
             TRY_CAST(test_item_set_section_id AS INTEGER) sec, any_value(trim(item_name)) item_name
      FROM read_csv('{grp_f}', {RD}) WHERE TRY_CAST(test_class_id AS INTEGER) = 4
      GROUP BY 1, 2, 3""")
q("""CREATE OR REPLACE TABLE anc AS
     WITH RECURSIVE up AS (
       SELECT id, sec, pid, item_name leaf, item_name top, 0 depth FROM grp WHERE id <> 0
       UNION ALL
       SELECT up.id, up.sec, g.pid, up.leaf, g.item_name, up.depth + 1
       FROM up JOIN grp g ON g.id = up.pid AND g.sec = up.sec
       WHERE up.pid <> 0 AND up.depth < 15)
     SELECT id, sec, any_value(leaf) leaf, arg_max(top, depth) top FROM up GROUP BY id, sec""")
q(f"""CREATE OR REPLACE TABLE rfr AS
      SELECT rfr_id, arg_max(descr, sec) descr, arg_max(leaf, sec) component, arg_max(top, sec) category
      FROM (SELECT TRY_CAST(d.rfr_id AS INTEGER) rfr_id,
                   TRY_CAST(d.test_item_set_section_id AS INTEGER) sec,
                   trim(coalesce(nullif(trim(d.rfr_desc), ''), d.rfr_insp_manual_desc)) descr,
                   coalesce(a.leaf, 'Other') leaf, coalesce(a.top, 'Other') top
            FROM read_csv('{det_f}', {RD}) d
            LEFT JOIN anc a ON a.id = TRY_CAST(d.test_item_id AS INTEGER)
                           AND a.sec = TRY_CAST(d.test_item_set_section_id AS INTEGER)
            WHERE TRY_CAST(d.test_class_id AS INTEGER) = 4)
      WHERE rfr_id IS NOT NULL GROUP BY rfr_id""")
log("defect codes:", q("SELECT count(*), count(DISTINCT category) FROM rfr").fetchone())
log("categories:", [r[0] for r in q("SELECT category FROM rfr GROUP BY 1 ORDER BY count(*) DESC LIMIT 25").fetchall()])
unk = q("SELECT count(*) FROM (SELECT DISTINCT rfr_id FROM items) i LEFT JOIN rfr USING(rfr_id) WHERE rfr.rfr_id IS NULL").fetchone()[0]
log("defect codes used but missing from lookup:", unk)
log("defect type codes:", q("SELECT t, count(*) FROM items GROUP BY 1 ORDER BY 2 DESC").fetchall())

# ---------- normal tests ----------
q("""CREATE OR REPLACE TABLE nt AS
     SELECT t.*, year(test_date) ty, year(first_use_date) ry FROM tests t
     WHERE test_type = 'NT' AND test_result IN ('P', 'F', 'PRS') AND first_use_date IS NOT NULL
       AND make <> '' AND model <> '' AND make IS NOT NULL AND model IS NOT NULL
       AND year(first_use_date) BETWEEN 1960 AND year(test_date)""")
q("""CREATE OR REPLACE TABLE tflags AS
     SELECT test_id, bool_or(d) dang, bool_or(t IN ('F', 'P')) anyfail, count(*) FILTER (t = 'A') n_adv
     FROM items GROUP BY test_id""")
q(f"""CREATE OR REPLACE TABLE keep AS
      SELECT make, model, count(*) n FROM nt WHERE ty = {Y1} GROUP BY 1, 2 HAVING count(*) >= {MIN_MODEL}""")
nk = q("SELECT count(*), sum(n) FROM keep").fetchone()
tot = q(f"SELECT count(*) FROM nt WHERE ty = {Y1}").fetchone()[0]
log("models kept:", nk, "of", tot, "normal tests in", Y1)
meta["models_kept"], meta["normal_tests_latest_year"] = nk[0], tot
meta["normal_tests_in_kept_models"] = nk[1]


def out(name, sql):
    path = os.path.join(OUT, name)
    q(f"COPY ({sql}) TO '{path}' (HEADER, DELIMITER ',')")
    n = q(f"SELECT count(*) FROM read_csv('{path}', header=true, all_varchar=true)").fetchone()[0]
    log("wrote", name, n, "rows", os.path.getsize(path), "bytes")


AGG = """count(*) n, count(*) FILTER (test_result = 'P') n_pass, count(*) FILTER (test_result = 'F') n_fail,
         count(*) FILTER (test_result = 'PRS') n_prs, count(*) FILTER (f.dang) n_dangerous,
         count(*) FILTER (f.n_adv > 0) n_with_advisory,
         round(quantile_cont(mileage, 0.25) FILTER (mileage > 0)) mi_p25,
         round(quantile_cont(mileage, 0.5) FILTER (mileage > 0)) mi_p50,
         round(quantile_cont(mileage, 0.75) FILTER (mileage > 0)) mi_p75"""

out("model_year.csv", f"""SELECT n.make, n.model, n.ry reg_year, n.ty test_year, {AGG}
      FROM nt n JOIN keep k USING (make, model) LEFT JOIN tflags f USING (test_id)
      GROUP BY ALL HAVING count(*) >= {MIN_CELL} ORDER BY 1, 2, 4, 3""")
out("model_fuel.csv", f"""SELECT n.make, n.model, n.fuel_type, n.ty test_year, {AGG}
      FROM nt n JOIN keep k USING (make, model) LEFT JOIN tflags f USING (test_id)
      GROUP BY ALL HAVING count(*) >= {MIN_CELL} ORDER BY 1, 2, 4, 3""")
out("benchmark_age.csv", f"""SELECT n.ry reg_year, n.ty test_year, {AGG}
      FROM nt n LEFT JOIN tflags f USING (test_id) GROUP BY ALL ORDER BY 2, 1""")

q(f"""CREATE OR REPLACE TABLE fi AS
      SELECT n.make, n.model, n.ry, i.test_id, i.t, i.d, r.rfr_id, r.descr, r.component, r.category
      FROM nt n JOIN keep k USING (make, model) JOIN items i USING (test_id) JOIN rfr r USING (rfr_id)
      WHERE n.ty = {Y1}""")
out("fail_category.csv", f"""SELECT make, model, ry reg_year, category, count(DISTINCT test_id) n_tests
      FROM fi WHERE t IN ('F', 'P') GROUP BY ALL HAVING count(DISTINCT test_id) >= 5 ORDER BY 1, 2, 3, 5 DESC""")
out("benchmark_category.csv", f"""SELECT n.ry reg_year, r.category, count(DISTINCT i.test_id) n_tests
      FROM nt n JOIN items i USING (test_id) JOIN rfr r USING (rfr_id)
      WHERE n.ty = {Y1} AND i.t IN ('F', 'P') GROUP BY ALL ORDER BY 1, 3 DESC""")
out("defects_model.csv", """SELECT * FROM (
        SELECT make, model, CASE WHEN t = 'A' THEN 'advisory' WHEN t = 'M' THEN 'minor' ELSE 'fail' END kind,
               rfr_id, any_value(category) category, any_value(component) component, any_value(descr) descr,
               count(DISTINCT test_id) n_tests, count(DISTINCT test_id) FILTER (d) n_dangerous
        FROM fi GROUP BY 1, 2, 3, 4)
      QUALIFY row_number() OVER (PARTITION BY make, model, kind ORDER BY n_tests DESC) <= 25
      ORDER BY 1, 2, 3, n_tests DESC""")
out("defects_model_year.csv", """SELECT * FROM (
        SELECT make, model, ry reg_year, rfr_id, any_value(component) component, any_value(descr) descr,
               count(DISTINCT test_id) n_tests
        FROM fi WHERE t IN ('F', 'P') GROUP BY 1, 2, 3, 4 HAVING count(DISTINCT test_id) >= 5)
      QUALIFY row_number() OVER (PARTITION BY make, model, reg_year ORDER BY n_tests DESC) <= 8
      ORDER BY 1, 2, 3, n_tests DESC""")

# ---------- same car, two years running ----------
if Y0:
    for y in (Y0, Y1):
        q(f"""CREATE OR REPLACE TABLE v{y} AS
              SELECT n.vehicle_id, n.test_id, n.test_date d, n.mileage mi, n.make, n.model, n.ry, n.test_result
              FROM nt n JOIN (SELECT vehicle_id, arg_min(test_id, test_date) test_id FROM nt
                              WHERE ty = {y} GROUP BY vehicle_id) x USING (vehicle_id, test_id)""")
    q(f"""CREATE OR REPLACE TABLE pairs AS
          SELECT a.vehicle_id, a.make, a.model, a.ry, a.test_id t0, b.test_id t1, a.d d0, b.d d1, a.mi m0, b.mi m1,
                 b.test_result r1
          FROM v{Y0} a JOIN v{Y1} b USING (vehicle_id) JOIN keep k ON k.make = a.make AND k.model = a.model""")
    n0 = q(f"SELECT count(*) FROM v{Y0}").fetchone()[0]
    npair = q("SELECT count(*) FROM pairs").fetchone()[0]
    same = q(f"SELECT avg((a.make = b.make AND a.model = b.model)::INT) FROM v{Y0} a JOIN v{Y1} b USING (vehicle_id)").fetchone()[0]
    log("vehicles tested in", Y0, ":", n0, "pairs in kept models:", npair, "same make/model share:", same)
    meta["vehicles_previous_year"], meta["pairs_kept_models"], meta["pair_same_model_share"] = n0, npair, same

    out("mileage_pairs.csv", f"""SELECT make, model, ry reg_year, count(*) n_pairs,
            count(*) FILTER (m0 > 0 AND m1 > 0) n_both_readings,
            count(*) FILTER (m0 > 0 AND m1 > 0 AND m1 < m0) n_lower,
            count(*) FILTER (m0 > 0 AND m1 > 0 AND m1 < m0 - 1000) n_lower_1000,
            round(quantile_cont(am, 0.25)) annual_p25, round(quantile_cont(am, 0.5)) annual_p50,
            round(quantile_cont(am, 0.75)) annual_p75, count(am) n_annual
          FROM (SELECT *, CASE WHEN m0 > 0 AND m1 >= m0 AND d1 - d0 BETWEEN 180 AND 550
                               AND (m1 - m0) * 365.0 / (d1 - d0) < 100000
                          THEN (m1 - m0) * 365.0 / (d1 - d0) END am FROM pairs)
          GROUP BY ALL HAVING count(*) >= {MIN_CELL} ORDER BY 1, 2, 3""")

    for level in ("category", "component"):
        q(f"""CREATE OR REPLACE TABLE adv0 AS
              SELECT DISTINCT p.vehicle_id, p.make, p.model, r.{level} g
              FROM pairs p JOIN items i ON i.test_id = p.t0 AND i.t = 'A' JOIN rfr r USING (rfr_id)""")
        q(f"""CREATE OR REPLACE TABLE fail1 AS
              SELECT DISTINCT p.vehicle_id, p.make, p.model, r.{level} g
              FROM pairs p JOIN items i ON i.test_id = p.t1 AND i.t IN ('F', 'P') JOIN rfr r USING (rfr_id)""")
        out(f"advisory_followup_{level}.csv", f"""
            WITH m AS (SELECT make, model, count(*) n_pairs FROM pairs GROUP BY 1, 2),
                 a AS (SELECT make, model, g, count(*) n_adv FROM adv0 GROUP BY 1, 2, 3),
                 f AS (SELECT make, model, g, count(*) n_fail FROM fail1 GROUP BY 1, 2, 3),
                 af AS (SELECT a.make, a.model, a.g, count(*) n_adv_fail
                        FROM adv0 a JOIN fail1 f USING (vehicle_id, make, model, g) GROUP BY 1, 2, 3)
            SELECT a.make, a.model, a.g {level}, m.n_pairs, a.n_adv, coalesce(af.n_adv_fail, 0) n_adv_then_fail,
                   coalesce(f.n_fail, 0) n_fail_total
            FROM a JOIN m USING (make, model) LEFT JOIN f USING (make, model, g) LEFT JOIN af USING (make, model, g)
            WHERE a.n_adv >= {MIN_ADV} ORDER BY 1, 2, 5 DESC""")

    out("not_seen_again.csv", f"""
        WITH last AS (SELECT vehicle_id, max(test_date) last_d FROM tests GROUP BY vehicle_id)
        SELECT a.make, a.model, a.ry reg_year, count(*) n_tested,
               count(*) FILTER (l.last_d >= a.d + INTERVAL 180 DAY) n_seen_again,
               round(quantile_cont(a.mi, 0.5) FILTER (a.mi > 0 AND l.last_d < a.d + INTERVAL 180 DAY)) mi_p50_not_seen,
               count(*) FILTER (a.test_result = 'F') n_failed_first,
               count(*) FILTER (a.test_result = 'F' AND l.last_d < a.d + INTERVAL 180 DAY) n_failed_first_not_seen
        FROM v{Y0} a JOIN keep k USING (make, model) JOIN last l USING (vehicle_id)
        WHERE a.d < DATE '{Y0}-10-01'
        GROUP BY ALL HAVING count(*) >= {MIN_CELL} ORDER BY 1, 2, 3""")
    out("benchmark_pairs.csv", f"""
        WITH last AS (SELECT vehicle_id, max(test_date) last_d FROM tests GROUP BY vehicle_id)
        SELECT a.ry reg_year, count(*) FILTER (a.d < DATE '{Y0}-10-01') n_tested,
               count(*) FILTER (a.d < DATE '{Y0}-10-01' AND l.last_d >= a.d + INTERVAL 180 DAY) n_seen_again,
               count(b.vehicle_id) n_pairs,
               count(*) FILTER (a.mi > 0 AND b.mi > 0) n_both_readings,
               count(*) FILTER (a.mi > 0 AND b.mi > 0 AND b.mi < a.mi) n_lower,
               count(*) FILTER (a.mi > 0 AND b.mi > 0 AND b.mi < a.mi - 1000) n_lower_1000,
               round(quantile_cont(CASE WHEN a.mi > 0 AND b.mi >= a.mi AND b.d - a.d BETWEEN 180 AND 550
                     AND (b.mi - a.mi) * 365.0 / (b.d - a.d) < 100000
                     THEN (b.mi - a.mi) * 365.0 / (b.d - a.d) END, 0.5)) annual_p50
        FROM v{Y0} a JOIN last l USING (vehicle_id) LEFT JOIN v{Y1} b USING (vehicle_id)
        GROUP BY ALL ORDER BY 1""")

meta["seconds"] = round(time.time() - T0)
json.dump(meta, open(os.path.join(OUT, "meta.json"), "w"), indent=1)
log("done")
