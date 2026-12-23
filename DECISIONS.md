# Qərar Jurnalı (`DECISIONS.md`)

Tələbə: Şəmiyev Şamil (`M2026201143` / `2026201143`)

---

## Qərar 1: Shuffle Partition Sayı (`spark.sql.shuffle.partitions`)

- **Seçim:** `8` (lokal maşının məntiqi nüvə sayına bərabər)
- **Rədd edilən alternativ:** Spark-ın standart `200` dəyəri
- **Səbəb:** `5.3M` sətirlik (~100 MB) datasetdə və `8` nüvəli lokal mühitdə `200` partition artıq task yaratma və planlama (scheduling) yükü gətirir. Ölçmələrdə `shuffle.partitions=8` (`1.22 s`) `200`-dən (`1.85 s`) ~34% daha sürətli işlədi.

---

## Qərar 2: Join Strategiyası (`trips` × `zones`)

- **Seçim:** `BroadcastHashJoin` (`F.broadcast(zones_df)` / `/*+ BROADCAST(z) */`)
- **Rədd edilən alternativ:** `SortMergeJoin` (`autoBroadcastJoinThreshold = -1`)
- **Səbəb:** `zones_2026201143.csv` cəmi `143` sətirdən ibarətdir (~4.5 KiB). Onu broadcast etməklə `5.3M` sətirlik `trips` cədvəlinin shuffle (`Exchange`) və `Sort` olunmasının qarşısı alınır. Nəticədə `BroadcastHashJoin` (`3.43 s` DF / `2.25 s` SQL) `SortMergeJoin`-dən (`5.03 s`) daha sürətli icra olundu.

---

## Qərar 3: Data Lake Partition Açarı

- **Seçim:** `pickup_date` (gün üzrə `partitionBy("pickup_date")`) və yazmazdan əvvəl `repartition("pickup_date")`
- **Rədd edilən alternativlər:**
  1. `pickup_zone` üzrə partitionlama (`143` qovluq, lakin `zone_id=40` `38.44%` skew yaradır)
  2. `month` üzrə partitionlama (yalnız `3` qovluq, gündəlik sorğular üçün kifayət qədər daraltmır)
  3. `pickup_ts` (saniyə səviyyəsində — milyonlarla xırda fayl problemi yaradar)
- **Səbəb:** Analitik sorğular əsasən tarix aralığına görə filtrələnir (`84` gün = `84` balanslı qovluq, hər qovluqda 1 Parquet faylı). Bir günü filtrləyən sorğuda `PartitionFilters: [(pickup_date = 2026-01-15)]` ilə partition pruning işləyir və sorğu `1.03 s`-də tamamlanır.

---

## Qərar 4: Skew Həlli Strategiyası

- **Seçim:** `trip_id % 16` ilə deterministik salting + 2 mərhələli aqreqasiya (AQE aktiv)
- **Rədd edilən alternativ:** AQE-ni söndürüb `rand()` ilə salting etmək
- **Səbəb:** `trip_id % 16` təkrarlanabilən (deterministic) paylanma verir və `zone_id=40`-ın `2,037,799` sətrini 16 hissəyə bölür. AQE aktiv olduqda 2-ci mərhələdəki kiçik partition-lar birləşdirilir və nəticə `0.40 s`-də alınır.
