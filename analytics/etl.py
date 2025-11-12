from __future__ import annotations

import argparse
import json
import os
import re
import shutil
from pathlib import Path
from typing import Any
from typing import Dict
from typing import List

from pyspark.sql import SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


RAW_FILE = "purchases_raw.csv"
CONF_FILE = "confirmed_purchases.csv"
COST_FILE = "costs_daily.csv"
SESS_FILE = "sessions.csv"
AF_FILE = "af_postbacks_raw.csv"


RAW_TS = "event_time_utc"
CONF_TS = "event_time_utc"
SESS_TS = "event_timestamp_utc"
RAW_USER = "appsflyer_id"
CONF_USER = "appsflyer_id"
SESS_USER = "user_id"
RAW_AMT = "revenue_usd"
CONF_AMT = "revenue_usd"
RAW_PID = "receipt_id"
CONF_PID = "receipt_id"
RAW_EVENT = "event_name"
RAW_CAMPAIGN_COL = "campaign"
CONF_CAMPAIGN_COL = "campaign"
COST_DATE_COL = "date"
COST_CAMPAIGN_COL = "campaign"
COST_COST_COL = "ad_cost_usd"

# ISO 8601: 2025-10-20T09:00:00Z
ISO_Z = "yyyy-MM-dd'T'HH:mm:ss'Z'"


@F.udf(StringType())
def norm_campaign_udf(s: str) -> str:
    if s is None:
        return None
    x = s.upper().strip()
    x = re.sub(r"[^A-Z0-9]+", " ", x)
    x = re.sub(r"\s+", " ", x).strip()
    x = x.replace(" ", "_")
    return None if x == "NAN" else x


def penultimate_or_last_date_str(dates: List[str]) -> str | None:
    uniq = sorted({d for d in dates if d})
    if not uniq:
        return None
    return uniq[-2] if len(uniq) >= 2 else uniq[-1]


def run_pipeline(data_dir: str | Path = "data") -> Dict[str, Any]:
    base = Path(data_dir)
    outdir = base / "reports"
    outdir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder.appName("case-etl-spark")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    raw = spark.read.option("header", True).csv(str(base / RAW_FILE))
    conf = spark.read.option("header", True).csv(str(base / CONF_FILE))
    costs = spark.read.option("header", True).csv(str(base / COST_FILE))
    sess = spark.read.option("header", True).csv(str(base / SESS_FILE))
    af_path = base / AF_FILE
    if af_path.exists():
        af_raw = spark.read.option("header", True).csv(str(af_path))
        raw = raw.unionByName(af_raw, allowMissingColumns=True)

    # ---------------- purchases_curated.csv ----------------
    raw = (
        raw.withColumn(
            RAW_AMT,
            F.regexp_replace(F.col(RAW_AMT).cast(StringType()), ",", "."),
        )
        .withColumn(RAW_AMT, F.col(RAW_AMT).cast("double"))
        .na.fill({RAW_AMT: 0.0})
    )

    raw = raw.withColumn("campaign_norm",
                         norm_campaign_udf(F.col(RAW_CAMPAIGN_COL)))

    cur = raw
    if "status" in cur.columns:
        cur = (
            cur.withColumn("status_lc", F.lower(F.col("status")))
            .filter(F.col("status_lc") == F.lit("success"))
            .drop("status_lc")
        )
    if RAW_EVENT in cur.columns:
        cur = (
            cur.withColumn("event_lc", F.lower(F.col(RAW_EVENT)))
            .filter(F.col("event_lc") == F.lit("purchase"))
            .drop("event_lc")
        )

    if RAW_PID in raw.columns and "status" in raw.columns:
        bad = (
            raw.withColumn("status_lc", F.lower(F.col("status")))
            .filter(F.col("status_lc") == F.lit("chargeback"))
            .select(F.col(RAW_PID).cast(StringType()).alias("bad_receipt"))
            .distinct()
        )
        cur = (
            cur.join(
                bad,
                cur[RAW_PID].cast(StringType()) == bad["bad_receipt"],
                how="left",
            )
            .withColumn(
                RAW_AMT,
                F.when(F.col("bad_receipt").isNotNull(), F.lit(0.0)).otherwise(
                    F.col(RAW_AMT)
                ),
            )
            .drop("bad_receipt")
        )

    cur = cur.filter(F.col(RAW_AMT) > 0)

    cur = cur.withColumn(
        "composite",
        F.concat_ws(
            "|",
            F.col(RAW_USER).cast(StringType()),
            F.col(RAW_TS).cast(StringType()),
            F.col(RAW_EVENT).cast(StringType()),
            F.col(RAW_AMT).cast(StringType()),
        ),
    )

    w_comp = Window.partitionBy("composite").orderBy(
        F.col(RAW_TS).asc_nulls_last()
    )
    cur = (
        cur.withColumn("__rn", F.row_number().over(w_comp))
        .filter(F.col("__rn") == 1)
        .drop("__rn")
    )

    curated_cols = [
        RAW_USER,
        RAW_EVENT,
        RAW_TS,
        RAW_AMT,
        RAW_CAMPAIGN_COL,
        RAW_PID,
        "status",
        "campaign_norm",
        "composite",
    ]
    for col in curated_cols:
        if col not in cur.columns:
            cur = cur.withColumn(col, F.lit(None).cast(StringType()))

    tmp_dir = outdir / "_tmp_purchases_curated"
    if tmp_dir.exists():
        shutil.rmtree(tmp_dir)

    (
        cur.select(*curated_cols)
        .coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(str(tmp_dir))
    )
    part_files = list(tmp_dir.glob("part-*.csv"))
    if not part_files:
        raise RuntimeError("Spark çıktı dosyası bulunamadı (part-*.csv).")

    (outdir / "purchases_curated.csv").unlink(missing_ok=True)
    shutil.move(str(part_files[0]), str(outdir / "purchases_curated.csv"))
    shutil.rmtree(tmp_dir, ignore_errors=True)

    # ---------------- Reconciliation ----------------
    cur_ts = cur.withColumn("event_dt",
                            F.to_timestamp(F.col(RAW_TS), ISO_Z))
    conf_ts = conf.withColumn("event_dt",
                              F.to_timestamp(F.col(CONF_TS), ISO_Z))

    joined = (
        cur_ts.join(
            conf_ts,
            on=[cur_ts[RAW_USER] == conf_ts[CONF_USER]],
            how="left",
        )
        .withColumn(
            "time_diff",
            F.when(
                conf_ts["event_dt"].isNotNull(),
                F.abs(
                    F.unix_timestamp(conf_ts["event_dt"])
                    - F.unix_timestamp(cur_ts["event_dt"])
                ),
            ).otherwise(F.lit(None)),
        )
    )

    w_match = Window.partitionBy(
        cur_ts[RAW_USER], cur_ts[RAW_TS], cur_ts[RAW_AMT]
    ).orderBy(F.col("time_diff").asc_nulls_last())

    matched = (
        joined.withColumn("__rn", F.row_number().over(w_match))
        .filter(F.col("__rn") == 1)
        .drop("__rn")
    )

    matched_flag = matched.withColumn(
        "is_matched",
        (F.col("time_diff").isNotNull()) & (F.col("time_diff") <= F.lit(600)),
    )

    details_matched = (
        matched_flag.filter(F.col("is_matched"))
        .select(
            F.lit("matched").alias("type"),
            cur_ts[RAW_USER].cast(StringType()).alias("appsflyer_id"),
            cur_ts[RAW_TS].cast(StringType()).alias("af_event_time_utc"),
            conf_ts[CONF_TS].cast(StringType()).alias("cf_event_time_utc"),
            F.lit(None).cast(StringType()).alias("event_time_utc"),
            cur_ts[RAW_AMT].cast("double").alias("revenue_usd"),
        )
    )

    details_afonly = (
        matched_flag.filter(~F.col("is_matched"))
        .select(
            F.lit("af_only").alias("type"),
            cur_ts[RAW_USER].cast(StringType()).alias("appsflyer_id"),
            F.lit(None).cast(StringType()).alias("af_event_time_utc"),
            F.lit(None).cast(StringType()).alias("cf_event_time_utc"),
            cur_ts[RAW_TS].cast(StringType()).alias("event_time_utc"),
            cur_ts[RAW_AMT].cast("double").alias("revenue_usd"),
        )
    )

    matched_conf_keys = (
        matched_flag.filter(F.col("is_matched"))
        .select(
            conf_ts[CONF_TS].alias("_cf_ts"),
            conf_ts[CONF_USER].alias("_cf_user"),
        )
        .distinct()
    )

    conf_only = (
        conf_ts.join(
            matched_conf_keys,
            on=[
                conf_ts[CONF_TS] == matched_conf_keys["_cf_ts"],
                conf_ts[CONF_USER] == matched_conf_keys["_cf_user"],
            ],
            how="left_anti",
        )
        .select(
            F.lit("confirmed_only").alias("type"),
            conf_ts[CONF_USER].cast(StringType()).alias("appsflyer_id"),
            F.lit(None).cast(StringType()).alias("af_event_time_utc"),
            F.lit(None).cast(StringType()).alias("cf_event_time_utc"),
            conf_ts[CONF_TS].cast(StringType()).alias("event_time_utc"),
            conf_ts[CONF_AMT].cast("double").alias("revenue_usd"),
        )
    )

    detail_cols = [
        "type",
        "appsflyer_id",
        "af_event_time_utc",
        "cf_event_time_utc",
        "event_time_utc",
        "revenue_usd",
    ]
    details_df = (
        details_matched.select(*detail_cols)
        .unionByName(details_afonly.select(*detail_cols),
                     allowMissingColumns=True)
        .unionByName(conf_only.select(*detail_cols), allowMissingColumns=True)
    )

    summary_df = details_df.groupBy("type").count().withColumnRenamed("count", "n")
    summary_pd = {r["type"]: int(r["n"]) for r in summary_df.collect()}
    details_pd = [row.asDict(recursive=True) for row in details_df.collect()]

    (outdir / "reconciliation.json").write_text(
        json.dumps(
            {"summary": summary_pd, "details": details_pd},
            ensure_ascii=False,
            indent=2,
        )
    )

    # ---------------- ROAS (D-1) & anomaly ----------------
    cur_dates = (
        cur.withColumn(
            "date",
            F.date_format(F.to_timestamp(F.col(RAW_TS), ISO_Z), "yyyy-MM-dd"),
        )
        .withColumn("campaign", norm_campaign_udf(F.col(RAW_CAMPAIGN_COL)))
    )

    rev_daily = (
        cur_dates.groupBy("date", "campaign")
        .agg(F.sum(F.col(RAW_AMT)).alias("revenue_usd"))
    )

    costs_n = (
        costs.withColumn(
            "campaign", norm_campaign_udf(F.col(COST_CAMPAIGN_COL))
        ).withColumn(
            "date",
            F.date_format(F.to_date(F.col(COST_DATE_COL)), "yyyy-MM-dd"),
        )
    )

    if COST_COST_COL not in costs_n.columns:
        costs_n = costs_n.withColumn(COST_COST_COL, F.lit(None).cast("double"))

    cost_daily = (
        costs_n.groupBy("date", "campaign")
        .agg(F.sum(F.col(COST_COST_COL)).alias("ad_cost_usd"))
    )

    roas_all = (
        rev_daily.join(cost_daily, on=["date", "campaign"], how="full")
        .withColumn("revenue_usd",
                    F.coalesce(F.col("revenue_usd"), F.lit(0.0)))
        .withColumn(
            "roas",
            F.when(
                (F.col("ad_cost_usd").isNotNull()) & (F.col("ad_cost_usd") > 0),
                F.col("revenue_usd") / F.col("ad_cost_usd"),
            ).otherwise(F.lit(0.0)),
        )
    )

    rev_dates = [r["date"] for r in rev_daily.select("date").distinct().collect()]
    d1_key = penultimate_or_last_date_str(rev_dates)

    roas_d1_df = (
        roas_all.filter(F.col("date") == F.lit(d1_key))
        .select("date", "campaign", "revenue_usd", "ad_cost_usd", "roas")
    )
    roas_d1 = [r.asDict(recursive=True) for r in roas_d1_df.collect()]
    (outdir / "roas_d1.json").write_text(json.dumps(roas_d1, indent=2))

    roas_upto_d1 = roas_all.filter(F.col("date") <= F.lit(d1_key))
    w7 = (
        Window.partitionBy("campaign")
        .orderBy(F.col("date").cast("string"))
        .rowsBetween(-6, 0)
    )
    roas_with_avg = roas_upto_d1.withColumn("avg7", F.avg("roas").over(w7))

    anom_d1_df = (
        roas_with_avg.filter(F.col("date") == F.lit(d1_key))
        .withColumn("anomaly", F.col("roas") < 0.5 * F.col("avg7"))
        .select(
            F.col("date"),
            F.col("campaign"),
            F.col("roas").alias("roas_d1"),
            F.col("avg7"),
            F.col("anomaly"),
        )
    )
    anomalies = [r.asDict(recursive=True) for r in anom_d1_df.collect()]
    (outdir / "roas_anomaly.json").write_text(json.dumps(anomalies, indent=2))

    # ---------------- ARPDAU (D-1) ----------------
    sess_d = sess.withColumn(
        "date",
        F.date_format(F.to_timestamp(F.col(SESS_TS), ISO_Z), "yyyy-MM-dd"),
    )
    dau_df = sess_d.groupBy("date").agg(
        F.countDistinct(F.col(SESS_USER)).alias("dau")
    )

    ar_base = (
        rev_daily.withColumnRenamed("revenue_usd", "revenue")
        .join(dau_df, on="date", how="left")
    )

    arpdau_df = ar_base.withColumn(
        "arpdau",
        F.when(
            F.col("dau") > 0,
            F.col("revenue") / F.col("dau"),
        ).otherwise(F.lit(None).cast("double")),
    )

    dlist2 = [r["date"] for r in arpdau_df.select("date").distinct().collect()]
    d1_key_arp = penultimate_or_last_date_str(dlist2)

    arpdau_d1_df = (
        arpdau_df.filter(F.col("date") == F.lit(d1_key_arp))
        .select("date", "campaign", "revenue", "dau", "arpdau")
    )

    arpdau_payload: List[Dict[str, Any]] = []
    for r in arpdau_d1_df.collect():
        obj = r.asDict(recursive=True)
        if obj.get("revenue") is not None:
            obj["revenue"] = round(float(obj["revenue"]), 2)
        arpdau_payload.append(obj)

    (outdir / "arpdau_d1.json").write_text(
        json.dumps(arpdau_payload, ensure_ascii=False, indent=2)
    )

    spark.stop()

    return {
        "reports": {
            "purchases_curated.csv": str(outdir / "purchases_curated.csv"),
            "reconciliation.json": str(outdir / "reconciliation.json"),
            "roas_d1.json": str(outdir / "roas_d1.json"),
            "roas_anomaly.json": str(outdir / "roas_anomaly.json"),
            "arpdau_d1.json": str(outdir / "arpdau_d1.json"),
        }
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Case outputs generator (PySpark)")
    parser.add_argument("--data-dir", default="data")
    args = parser.parse_args()
    result = run_pipeline(args.data_dir)
    print(json.dumps(result, ensure_ascii=False, indent=2))
