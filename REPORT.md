# Həftə 5 — Fərdi Tapşırıq Hesabatı: PySpark, Skew və Data Lake

- **Tələbə:** Şəmiyev Şamil
- **Tələbə ID:** `M2026201143` (Dataset ID: `2026201143`)
- **Qrup:** M656a
- **Tarix:** 2026-12-23 (`win-bqb9rr6cjhg\user`)
- **Mühit:** 8 məntiqi nüvə (CPU), 16 GB RAM (`17,162,358,784` bayt), Windows, Python 3.13.2, OpenJDK 21.0.13, PySpark 4.0.1, DuckDB 1.5.5

---

## Addım 1 — Hazırlıq

`gen_w5.py 2026201143` ilə `trips_2026201143/` (3 ay üzrə 3 Parquet faylı) və `zones_2026201143.csv` (143 zona) yaradıldı. `local[*]` rejimində `w5_2026201143` adlı `SparkSession` açıldı.

- **Ümumi sətir sayı:** `5,311,412`
- **Partition sayı (`rdd.getNumPartitions()`):** `8` (6 aktiv partition: 0–5, hər biri ~595K–1.05M sətir)
- **Oxuma və sayma müddəti:** `5.14 s`

**Sxem:**
```text
root
 |-- trip_id: long (nullable = true)
 |-- pickup_ts: timestamp_ntz (nullable = true)
 |-- pickup_zone: long (nullable = true)
 |-- distance_km: double (nullable = true)
 |-- fare: double (nullable = true)
 |-- payment: string (nullable = true)
```

---

## Addım 2 — Data Təmizləmə (Python UDF olmadan)

Bütün təmizləmə əməliyyatları yalnız Spark-ın daxili funksiyaları (`F.col`, `F.lower`, `F.trim`, `F.to_date`) ilə icra olundu.

| Problem | Tapılan say | Seçilən qayda |
|---|---:|---|
| Mənfi və ya 0 gediş haqqı (`fare <= 0`) | `10,411` | `fare > 0` şərti ilə filtrləndi |
| Etibarsız məsafə (`distance_km <= 0`) | `13` | `distance_km > 0` şərti ilə filtrləndi |
| `NULL` dəyərlər | `0` | `dropna(...)` ilə qorundu |
| `payment` yazılış fərqləri (`"CARD "`, `"card"`) | `1,328,053` (`"CARD "`) | `F.lower(F.trim(F.col("payment")))` ilə normallaşdırıldı |

- **Təmizlənmiş sətir sayı:** `5,300,988` (silindi: `10,424` sətir, müddət: `4.12 s`)
- **Təmizlənmiş ödəniş paylanması:** `card`: `2,649,321` | `cash`: `1,326,369` | `app`: `1,325,298`

---

## Addım 3 — Join və Aqreqasiya (Rayon × Gün)

`zones_2026201143.csv` (143 sətir) cədvəli ilə join edilərək `district × pickup_date` üzrə gediş sayı, ümumi gəlir və orta məsafə hesablandı (`1,008` nəticə sətri).

| Variant | Join tipi (`explain()`) | Müddət |
|---|---|---:|
| DataFrame API (`F.broadcast(zones_df)`) | `BroadcastHashJoin Inner BuildRight` | `3.43 s` |
| Spark SQL (`/*+ BROADCAST(z) */`) | `BroadcastHashJoin Inner BuildRight` | `2.25 s` |
| Broadcast-sız (`autoBroadcastJoinThreshold = -1`) | `SortMergeJoin Inner` | `5.03 s` |

**İzah:** `BroadcastHashJoin` kiçik `zones` cədvəlini (`143` sətir) bütün executor-lara göndərdiyindən `5.3M` sətirlik `trips` cədvəlinin `Exchange` (shuffle) və `Sort` olunmasına ehtiyac qalmır. Broadcast söndürüldükdə isə Spark hər iki tərəfi `pickup_zone` üzrə shuffle (`Exchange`) və `Sort` edir (`SortMergeJoin`), bu da müddəti `5.03 s`-ə qaldırır.

---

## Addım 4 — Skew Analizi və Salting

Zona üzrə `groupBy` zamanı kəskin qeyri-bərabər paylanma (skew) aşkarlandı:
- **Skew yaradan zona:** `zone_id = 40` — **`2,037,799` gediş (`38.44%`)**, gəlir: `13,247,008.09`.
- Müqayisə üçün 2-ci yerdə olan `zone_id = 79` cəmi `23,384` gedişdir (`0.44%`).

**Spark UI müşahidəsi (`Addim 4b - Zone Skew GroupBy (AQE OFF)`, Stage 81):**
- 200 task arasında əksəriyyəti `0.0 B / 0` shuffle read ilə `5–16 ms` çəkdiyi halda, `zone_id = 40`-ın düşdüyü partition-da maksimal task müddəti `0.3 s` (median `62.0 ms`, min `5.0 ms`, 75th `95.0 ms`) olaraq qeydə alındı (`screenshots/spark_ui_skew_stage_metrics.png`).

**Salting (2 mərhələli aqreqasiya, `salt = trip_id % 16`) müqayisəsi:**

| Metod | AQE | Müddət | Nəticə eynidirmi? |
|---|---|---:|---|
| Adi `groupBy("pickup_zone")` | ON | `1.97 s` | — |
| Adi `groupBy("pickup_zone")` | OFF | `4.21 s` | Bəli |
| Salted 2-mərhələli `groupBy` (16 bucket) | OFF | `9.47 s` | Bəli (`True`) |
| Salted 2-mərhələli `groupBy` (16 bucket) | ON | `0.40 s` | Bəli (`True`) |

**Qeyd:** AQE söndürüldükdə `shuffle.partitions=200` səbəbindən 2 mərhələli salting `2 × 200 = 400` lokal shuffle task-ı yaratdığı üçün overhead artdı (`9.47 s`). AQE aktiv olduqda isə kiçik partition-lar birləşdirildiyi (`AQEShuffleRead coalesced`) üçün salting **`0.40 s`** ilə ən sürətli nəticəni verdi.

---

## Addım 5 — Performans Parametrləri (`shuffle.partitions` və `cache()`)

Eyni `clean_df` üzərindən iki ardıcıl aqreqasiya (`pickup_zone` və `payment` üzrə) ölçmələri:

| `spark.sql.shuffle.partitions` | `cache()` | Agg 1 | Agg 2 | Cəmi |
|---:|---|---:|---:|---:|
| `200` | `False` | `0.98 s` | `0.87 s` | `1.85 s` |
| `200` | `True` | `4.41 s` | `0.78 s` | `5.19 s` |
| `8` | `False` | `0.49 s` | `0.73 s` | **`1.22 s`** |
| `8` | `True` | `2.83 s` | `0.51 s` | `3.34 s` |

**Əsaslandırma:**
1. `8` nüvəli lokal maşında `200` shuffle partition artıq task planlama (scheduling) overhead-i yaradır; `8` partition CPU nüvələrinə tam uyğun gəldiyi üçün daha sürətlidir (`1.22 s` vs `1.85 s`).
2. Yalnız 2 sadə aqreqasiya üçün `cache()` sərfəli deyil: 5.3M sətri yaddaşa deserialize edib yazmaq `Agg 1`-i ləngidir (`0.49 s` → `2.83 s`), halbuki Parquet-dən yenidən oxumaq sütun əsaslı (columnar) və pushdown olduğu üçün cəmi `0.73 s` çəkir. `cache()` yalnız eyni DataFrame üzərində 4–5+ ağır əməliyyat və ya iterativ alqoritm işlədildikdə özünü doğruldur.

---

## Addım 6 — Data Lake və DuckDB Müqayisəsi

- `lake_2026201143/` qovluğuna `pickup_date` üzrə partitionlanmış Parquet yazıldı (`6.76 s`).
- **Yaradılan qovluq sayı (`pickup_date=*`):** `84`
- **Yaradılan Parquet fayl sayı:** `84`
- **1 gün (`2026-01-15`) sorğusu müddəti:** `1.03 s` (`12` rayon sətri)
- **Partition Pruning sübutu (`explain("formatted")`):**
  `PartitionFilters: [isnotnull(pickup_date#1218), (pickup_date#1218 = 2026-01-15)]` — Spark digər 83 qovluğu ümumiyyətlə oxumur.

**Spark vs DuckDB:**
Eyni təmizləmə + join + `district × pickup_date` aqreqasiyası DuckDB-də **`0.36 s`** çəkdi (PySpark Broadcast: `3.43 s`, yəni DuckDB ~9.5× sürətli). 5.3 milyon sətir (~100 MB Parquet) 16 GB RAM-lı tək maşın üçün "böyük data" deyil; JVM işəsalma və shuffle xərcləri olmadığı üçün bu həcmdə DuckDB tam kifayətdir. PySpark yalnız tək maşının RAM/disk həddini aşan (onlarla/yüzlərlə GB+) və paylanmış klaster tələb edən işlərdə zəruridir.

---

## Maraqlı Məsləhətlərdən Öyrəndiklərim

1. `df.explain("formatted")` fiziki planı nömrələnmiş ağac şəklində göstərərək `BroadcastHashJoin`, `SortMergeJoin` və `PartitionFilters` detallarını asanlıqla oxumağa imkan verir.
2. `F.spark_partition_id()` ilə faylların partition-lara necə bölündüyünü (`1,048,576` sətirlik row-group hədlərini) rəqəmlə görmək mümkündür.
3. `setJobDescription(...)` Spark UI-da 74 job arasında konkret addımı dərhal tapmağı xeyli asanlaşdırır.
4. **16 nüvəli kompüterdə 1 task 30 s, qalan 15 task 1 s çəkərsə:** Bütün stage təxminən **30 saniyə** çəkir, çünki Spark-da növbəti stage (və ya job nəticəsi) cari stage-dəki bütün task-lar tamamlanmadan başlaya bilmir (*straggler / tail latency* problemi).

---

## Ekran Görüntüləri

- [spark_ui_jobs.png](screenshots/spark_ui_jobs.png) — `w5_2026201143` tətbiq adı və tamamlanmış job-lar
- [spark_ui_skew_stage_top.png](screenshots/spark_ui_skew_stage_top.png) — Skew Stage 81 ümumi məlumat
- [spark_ui_skew_stage_metrics.png](screenshots/spark_ui_skew_stage_metrics.png) — Skew Stage 81 task müddəti paylanması (Min/Median/Max)
- [spark_ui_sql.png](screenshots/spark_ui_sql.png) — Spark UI SQL sorğuları siyahısı
