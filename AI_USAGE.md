# Süni İntellekt İstifadəsi (`AI_USAGE.md`)

Bu tapşırıqda AI köməkçisindən (Antigravity) aşağıdakı mərhələlərdə köməkçi alət kimi istifadə edilmişdir:

1. **Mühit sazlanması:** Windows mühitində PySpark-ın `NativeIO$Windows.access0` xətasını aradan qaldırmaq üçün `winutils.exe` və `hadoop.dll` (`HADOOP_HOME`) quraşdırılması.
2. **Kod strukturlaşdırılması:** `w5_analysis.py` skriptində bütün 6 addımın, vaxt ölçmələrinin (`time.perf_counter()`), salting məntiqinin və DuckDB müqayisəsinin vahid skriptdə yığılması.
3. **Spark UI və sənədləşmə:** `http://localhost:4040` üzərindən Spark UI ekran görüntülərinin çəkilməsi, `REPORT.md` və `DECISIONS.md` fayllarının tələblərə uyğun formatlanması.

Bütün ölçmələr, fiziki planlar (`explain("formatted")`) və Spark UI nəticələri lokal kompüterdə (`2026201143` ID-li fərdi dataset üzərində) real icra edilərək yoxlanılmışdır.
