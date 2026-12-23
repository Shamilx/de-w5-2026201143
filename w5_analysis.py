import os
import sys
import time
import glob
import argparse

if os.name == "nt" and os.path.exists(r"C:\hadoop\bin\winutils.exe"):
    os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
    os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ.get("PATH", "")

import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SID = "2026201143"
TRIPS_PATH = f"trips_{SID}/*.parquet"
ZONES_PATH = f"zones_{SID}.csv"
LAKE_PATH = f"lake_{SID}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep-ui", action="store_true", help="Keep Spark UI alive at localhost:4040")
    args = parser.parse_args()

    print("=" * 70)
    print(f"Həftə 5 — Fərdi Tapşırıq | Tələbə ID: {SID}")
    print("=" * 70)

    # ------------------------------------------------------------------
    # ADDIM 1: Hazırlıq
    # ------------------------------------------------------------------
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName(f"w5_{SID}")
        .config("spark.driver.memory", "4g")
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext

    sc.setJobDescription("Addim 1 - Hazirliq: oxuma ve say")
    t0 = time.perf_counter()
    raw_df = spark.read.parquet(TRIPS_PATH)
    total_rows = raw_df.count()
    num_parts = raw_df.rdd.getNumPartitions()
    t1 = time.perf_counter()

    print(f"\n[ADDIM 1] Hazırlıq ({t1 - t0:.2f} s)")
    print(f"SparkSession adı: {spark.sparkContext.appName}")
    print(f"Master: {spark.sparkContext.master}")
    print(f"Ümumi sətir sayı: {total_rows:,}")
    print(f"Partition sayı (rdd.getNumPartitions()): {num_parts}")
    print("Sxem:")
    raw_df.printSchema()

    sc.setJobDescription("Addim 1 - Partition paylanmasi")
    print("İlkin partition paylanması (spark_partition_id):")
    raw_df.groupBy(F.spark_partition_id().alias("partition_id")).count().orderBy("partition_id").show(20)

    # ------------------------------------------------------------------
    # ADDIM 2: Təmizləmə (Python UDF olmadan)
    # ------------------------------------------------------------------
    sc.setJobDescription("Addim 2 - Data keyfiyyeti yoxlanisi")
    t0 = time.perf_counter()
    neg_fare_cnt = raw_df.filter(F.col("fare") <= 0).count()
    bad_dist_cnt = raw_df.filter(F.col("distance_km") <= 0).count()
    null_cnt = raw_df.filter(
        F.col("trip_id").isNull()
        | F.col("pickup_ts").isNull()
        | F.col("pickup_zone").isNull()
        | F.col("distance_km").isNull()
        | F.col("fare").isNull()
        | F.col("payment").isNull()
    ).count()

    print(f"\n[ADDIM 2] Təmizləmə")
    print(f"Mənfi və ya 0 gediş haqqı (fare <= 0): {neg_fare_cnt:,}")
    print(f"Etibarsız məsafə (distance_km <= 0): {bad_dist_cnt:,}")
    print(f"NULL dəyər olan sətirlər: {null_cnt:,}")

    print("Ödəniş üsullarının ilkin paylanması:")
    raw_df.groupBy("payment").count().orderBy(F.desc("count")).show()

    sc.setJobDescription("Addim 2 - Temizlenmis DataFrame")
    clean_df = (
        raw_df
        .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
        .dropna(subset=["trip_id", "pickup_ts", "pickup_zone", "distance_km", "fare", "payment"])
        .withColumn("payment", F.lower(F.trim(F.col("payment"))))
        .withColumn("pickup_date", F.to_date(F.col("pickup_ts")))
    )
    clean_cnt = clean_df.count()
    t1 = time.perf_counter()

    print(f"Təmizlənmiş sətir sayı: {clean_cnt:,} (silindi: {total_rows - clean_cnt:,}, vaxt: {t1 - t0:.2f} s)")
    print("Təmizlənmiş ödəniş üsulları:")
    clean_df.groupBy("payment").count().orderBy(F.desc("count")).show()

    # ------------------------------------------------------------------
    # ADDIM 3: Join və aqreqasiya
    # ------------------------------------------------------------------
    print("\n[ADDIM 3] Join və aqreqasiya (Rayon x Gün)")
    zones_df = spark.read.option("header", True).option("inferSchema", True).csv(ZONES_PATH)
    print(f"Zonalar cədvəli sətir sayı: {zones_df.count()}")

    # 3a: Broadcast Join (DataFrame API)
    sc.setJobDescription("Addim 3a - Broadcast Join DF")
    t0 = time.perf_counter()
    joined_bc = clean_df.join(F.broadcast(zones_df), clean_df.pickup_zone == zones_df.zone_id, "inner")
    agg_bc = (
        joined_bc
        .groupBy("district", "pickup_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
        )
        .orderBy("district", "pickup_date")
    )
    bc_rows = agg_bc.collect()
    t_bc = time.perf_counter() - t0
    print(f"Broadcast Join (DF API) müddəti: {t_bc:.2f} s (nəticə sətir sayı: {len(bc_rows)})")
    print("Broadcast Join fiziki planı:")
    agg_bc.explain("formatted")
    print("Nümunə nəticə (ilk 10 sətir):")
    agg_bc.show(10)

    # 3b: Spark SQL
    sc.setJobDescription("Addim 3b - Spark SQL")
    clean_df.createOrReplaceTempView("trips_clean")
    zones_df.createOrReplaceTempView("zones")
    t0 = time.perf_counter()
    agg_sql = spark.sql("""
        SELECT /*+ BROADCAST(z) */
            z.district,
            t.pickup_date,
            COUNT(*) AS trip_count,
            ROUND(SUM(t.fare), 2) AS total_revenue,
            ROUND(AVG(t.distance_km), 2) AS avg_distance_km
        FROM trips_clean t
        INNER JOIN zones z ON t.pickup_zone = z.zone_id
        GROUP BY z.district, t.pickup_date
        ORDER BY z.district, t.pickup_date
    """)
    sql_rows = agg_sql.collect()
    t_sql = time.perf_counter() - t0
    print(f"Spark SQL (Broadcast) müddəti: {t_sql:.2f} s (nəticə sətir sayı: {len(sql_rows)})")

    # 3c: Broadcast-sız variant (SortMergeJoin / ShuffledHashJoin)
    sc.setJobDescription("Addim 3c - No-Broadcast Join")
    prev_threshold = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    t0 = time.perf_counter()
    joined_no_bc = clean_df.join(zones_df, clean_df.pickup_zone == zones_df.zone_id, "inner")
    agg_no_bc = (
        joined_no_bc
        .groupBy("district", "pickup_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
        )
        .orderBy("district", "pickup_date")
    )
    no_bc_rows = agg_no_bc.collect()
    t_no_bc = time.perf_counter() - t0
    print(f"Broadcast-sız Join müddəti: {t_no_bc:.2f} s (nəticə sətir sayı: {len(no_bc_rows)})")
    print("Broadcast-sız Join fiziki planı:")
    agg_no_bc.explain("formatted")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", prev_threshold)

    # ------------------------------------------------------------------
    # ADDIM 4: Skew analizi və Salting
    # ------------------------------------------------------------------
    print("\n[ADDIM 4] Skew analizi və Salting")
    # Skew-a səbəb olan zonanı tapmaq
    sc.setJobDescription("Addim 4a - Zone Skew GroupBy (AQE ON)")
    t0 = time.perf_counter()
    zone_agg_aqe = (
        clean_df
        .groupBy("pickup_zone")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
        )
        .orderBy(F.desc("trip_count"))
    )
    zone_rows_aqe = zone_agg_aqe.collect()
    t_skew_aqe = time.perf_counter() - t0

    hot_zone = zone_rows_aqe[0]["pickup_zone"]
    hot_cnt = zone_rows_aqe[0]["trip_count"]
    hot_pct = (hot_cnt / clean_cnt) * 100
    print(f"Ən böyük (skew) zona: zone_id={hot_zone}, gediş sayı={hot_cnt:,} ({hot_pct:.2f}%)")
    print("Top 5 zona:")
    for r in zone_rows_aqe[:5]:
        pct = (r["trip_count"] / clean_cnt) * 100
        print(f"  zone={r['pickup_zone']:>3} | count={r['trip_count']:,} ({pct:.2f}%) | rev={r['total_revenue']:,.2f}")

    # AQE söndürülmüş vəziyyətdə skew groupBy
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    sc.setJobDescription("Addim 4b - Zone Skew GroupBy (AQE OFF)")
    t0 = time.perf_counter()
    zone_agg_no_aqe = (
        clean_df
        .groupBy("pickup_zone")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.sum("fare"), 2).alias("total_revenue"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
        )
        .orderBy(F.desc("trip_count"))
    )
    zone_rows_no_aqe = zone_agg_no_aqe.collect()
    t_skew_no_aqe = time.perf_counter() - t0

    # Salting ilə iki mərhələli aqreqasiya (AQE OFF müqayisəsi üçün, həmçinin AQE ON)
    SALT_BUCKETS = 16
    sc.setJobDescription("Addim 4c - Salted 2-Stage GroupBy (AQE OFF)")
    t0 = time.perf_counter()
    salted_stage1 = (
        clean_df
        .withColumn("salt", F.col("trip_id") % SALT_BUCKETS)
        .groupBy("pickup_zone", "salt")
        .agg(
            F.count("*").alias("cnt"),
            F.sum("fare").alias("sum_fare"),
            F.sum("distance_km").alias("sum_dist"),
        )
    )
    salted_stage2 = (
        salted_stage1
        .groupBy("pickup_zone")
        .agg(
            F.sum("cnt").alias("trip_count"),
            F.round(F.sum("sum_fare"), 2).alias("total_revenue"),
            F.round(F.sum("sum_dist") / F.sum("cnt"), 2).alias("avg_distance_km"),
        )
        .orderBy(F.desc("trip_count"))
    )
    salted_rows = salted_stage2.collect()
    t_salted_no_aqe = time.perf_counter() - t0

    # AQE ON bərpa et və salted AQE ON ölç
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    sc.setJobDescription("Addim 4d - Salted 2-Stage GroupBy (AQE ON)")
    t0 = time.perf_counter()
    salted_rows_aqe = salted_stage2.collect()
    t_salted_aqe = time.perf_counter() - t0

    # Nəticələrin eyniliyini yoxla
    d1 = {r["pickup_zone"]: (r["trip_count"], r["total_revenue"], r["avg_distance_km"]) for r in zone_rows_aqe}
    d2 = {r["pickup_zone"]: (r["trip_count"], r["total_revenue"], r["avg_distance_km"]) for r in salted_rows}
    exact_match = (d1 == d2)
    print(f"\nSkew GroupBy (AQE ON): {t_skew_aqe:.2f} s")
    print(f"Skew GroupBy (AQE OFF): {t_skew_no_aqe:.2f} s")
    print(f"Salted 2-mərhələli GroupBy (AQE OFF, {SALT_BUCKETS} bucket): {t_salted_no_aqe:.2f} s")
    print(f"Salted 2-mərhələli GroupBy (AQE ON, {SALT_BUCKETS} bucket): {t_salted_aqe:.2f} s")
    print(f"Nəticələr tam eynidirmi? {exact_match}")

    # ------------------------------------------------------------------
    # ADDIM 5: Performans parametrləri (shuffle.partitions 200 vs 8, cache vs no-cache)
    # ------------------------------------------------------------------
    print("\n[ADDIM 5] Performans parametrləri (shuffle.partitions & cache)")
    perf_results = []
    for parts in [200, 8]:
        spark.conf.set("spark.sql.shuffle.partitions", str(parts))
        for use_cache in [False, True]:
            sc.setJobDescription(f"Addim 5 - parts={parts}, cache={use_cache}")
            df_test = (
                raw_df
                .filter((F.col("fare") > 0) & (F.col("distance_km") > 0))
                .withColumn("payment", F.lower(F.trim(F.col("payment"))))
            )
            if use_cache:
                df_test = df_test.cache()
                # Cache-i doldurmaq daxil olmaqla iki aqreqasiya
            t0 = time.perf_counter()
            r1 = df_test.groupBy("pickup_zone").agg(F.count("*").alias("cnt"), F.sum("fare").alias("rev")).collect()
            t_agg1 = time.perf_counter() - t0

            t1_start = time.perf_counter()
            r2 = df_test.groupBy("payment").agg(F.count("*").alias("cnt"), F.avg("distance_km").alias("avg_d")).collect()
            t_agg2 = time.perf_counter() - t1_start

            total_t = t_agg1 + t_agg2
            if use_cache:
                df_test.unpersist()

            perf_results.append((parts, use_cache, t_agg1, t_agg2, total_t))
            print(f"  shuffle.partitions={parts:>3} | cache={str(use_cache):<5} | Agg1={t_agg1:.2f}s | Agg2={t_agg2:.2f}s | Cəmi={total_t:.2f}s")

    # Restore shuffle partitions to 8 for data lake step
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    # ------------------------------------------------------------------
    # ADDIM 6: Data Lake (gün üzrə partitionlanmış Parquet) & DuckDB
    # ------------------------------------------------------------------
    print("\n[ADDIM 6] Data Lake və DuckDB müqayisəsi")
    sc.setJobDescription("Addim 6a - Data Lake write")
    t0 = time.perf_counter()
    (
        joined_bc
        .select("trip_id", "pickup_ts", "pickup_zone", "district", "distance_km", "fare", "payment", "pickup_date")
        .repartition("pickup_date")
        .write
        .mode("overwrite")
        .partitionBy("pickup_date")
        .parquet(LAKE_PATH)
    )
    t_lake_write = time.perf_counter() - t0

    day_folders = [d for d in os.listdir(LAKE_PATH) if d.startswith("pickup_date=")]
    parquet_files = glob.glob(os.path.join(LAKE_PATH, "pickup_date=*", "*.parquet"))
    print(f"Data Lake yazılma müddəti: {t_lake_write:.2f} s")
    print(f"Yaradılan qovluq sayı (pickup_date=*): {len(day_folders)}")
    print(f"Yaradılan Parquet fayl sayı: {len(parquet_files)}")

    sc.setJobDescription("Addim 6b - Partition Pruning Query")
    t0 = time.perf_counter()
    lake_df = spark.read.parquet(LAKE_PATH)
    one_day_df = (
        lake_df
        .filter(F.col("pickup_date") == "2026-01-15")
        .groupBy("district")
        .agg(F.count("*").alias("trips"), F.round(F.sum("fare"), 2).alias("revenue"))
    )
    one_day_rows = one_day_df.collect()
    t_prune = time.perf_counter() - t0
    print(f"1 gün (2026-01-15) sorğusu müddəti: {t_prune:.2f} s (sətir sayı: {len(one_day_rows)})")
    print("Partition pruning fiziki planı:")
    one_day_df.explain("formatted")

    # DuckDB müqayisəsi (eyni təmizləmə + join + rayon x gün aqreqasiyası)
    t0 = time.perf_counter()
    con = duckdb.connect()
    duck_res = con.execute(f"""
        SELECT
            z.district,
            CAST(t.pickup_ts AS DATE) AS pickup_date,
            COUNT(*) AS trip_count,
            ROUND(SUM(t.fare), 2) AS total_revenue,
            ROUND(AVG(t.distance_km), 2) AS avg_distance_km
        FROM read_parquet('{TRIPS_PATH}') t
        INNER JOIN read_csv_auto('{ZONES_PATH}') z
            ON t.pickup_zone = z.zone_id
        WHERE t.fare > 0 AND t.distance_km > 0
        GROUP BY z.district, CAST(t.pickup_ts AS DATE)
        ORDER BY z.district, pickup_date
    """).fetchall()
    t_duck = time.perf_counter() - t0
    print(f"\nDuckDB eyni sorğu müddəti: {t_duck:.2f} s (nəticə sətir sayı: {len(duck_res)})")
    print(f"Müqayisə: PySpark Broadcast ({t_bc:.2f} s) vs DuckDB ({t_duck:.2f} s)")

    if args.keep_ui:
        print("\nSpark UI aktivdir: http://localhost:4040 (dayandırmaq üçün Ctrl+C)")
        try:
            while True:
                time.sleep(5)
        except KeyboardInterrupt:
            pass

    spark.stop()


if __name__ == "__main__":
    main()
