# Analisis Error Logs & Solusi

## 🔴 Masalah yang Ditemukan

### 1. **Task Failure Mismatch**

**Symptom dari Logs:**
```
executor_state=success ← Spark job berhasil dijalankan
state=failed           ← Tapi Airflow menandai FAILED
```

**Root Cause:**
- DAG file memiliki **circular dependency** atau **conflicting dependency**
- Pipeline flow yang membingungkan menyebabkan task execution order tidak valid
- Spark job selesai (success di executor), tapi Airflow tidak bisa handle dependency sequence

**Penyebab Teknisnya:**
```python
# SEBELUMNYA (WRONG):
ingest_to_bronze >> [bronze_to_silver, transform_to_silver_gold]
bronze_to_silver >> transform_to_silver_gold >> backup_to_hdfs

# Flow yang jadi:
# 1. ingest_to_bronze start
# 2. Setelah selesai, BOTH bronze_to_silver & transform_to_silver_gold jalan parallel
# 3. transform_to_silver_gold depends on: ingest_to_bronze AND bronze_to_silver
# 4. Ini creates CONFLICT - timing issue, dependency not clear
```

### 2. **Deprecated Trigger Rule**
```
none_failed_or_skipped Trigger Rule is deprecated. 
Please use `none_failed_min_one_success`
```

**Masalah:**
- Airflow 2.6+ menonaktifkan `NONE_FAILED_OR_SKIPPED`
- Harus ganti ke `NONE_FAILED_MIN_ONE_SUCCESS`

### 3. **DAG Deactivation**
```
DAG lakehouse_local_pipeline is missing and will be deactivated
Deleted DAG lakehouse_local_pipeline in serialized_dag table
```

**Penyebab:**
- Error saat parsing DAG file (circular dependency)
- Airflow scheduler mendeteksi DAG invalid
- DAG di-deactivate > tidak bisa di-trigger
- Task yang sedang jalan ter-interrupt

---

## ✅ Solusi yang Diterapkan

### 1. **Simplify Pipeline Dependency**

**SETELAH (CORRECT):**
```python
ingest_to_bronze >> bronze_to_silver >> transform_to_silver_gold >> backup_to_hdfs
```

**Alur yang Jelas:**

**A) Scheduled Run (Harian - @daily):**
```
ingest_to_bronze (✓ generate sample data)
       ↓
bronze_to_silver (✓ baca file dari MinIO)
       ↓
transform_to_silver_gold (✓ aggregation)
       ↓
backup_to_hdfs (✓ backup)
```

**B) Triggered Run (dari Upload App):**
```
ingest_to_bronze (SKIPPED - tidak generate sample)
       ↓
bronze_to_silver (✓ baca file yang di-upload)
       ↓  [trigger_rule = NONE_FAILED_MIN_ONE_SUCCESS]
transform_to_silver_gold (✓ tetap jalan)
       ↓
backup_to_hdfs (✓ backup)
```

### 2. **Update Trigger Rules**

```python
# bronze_to_silver trigger rules
trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS

# transform_to_silver_gold trigger rules  
trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS
# Ini memastikan task bisa jalan kalau salah satu upstream OK
# (ingest_to_bronze ATAU bronze_to_silver)
```

**Kenapa `NONE_FAILED_MIN_ONE_SUCCESS`?**
- Minimal 1 upstream task harus succeed
- Jika ada upstream yang skipped, tidak perlu semua selesai
- Perfect untuk triggered vs scheduled flow

### 3. **Clear Comments & Documentation**

Ditambahkan comment yang jelas di DAG:
```python
# Scheduled run (daily):
#   ingest_to_bronze → transform_to_silver_gold → backup_to_hdfs
#
# Triggered run (from upload):
#   ingest_to_bronze (skipped) 
#   → bronze_to_silver → transform_to_silver_gold → backup_to_hdfs
```

---

## 🧪 Testing & Verification

### Before Testing, Clean Up Old Failed Runs:

```bash
# Di WSL
docker-compose exec airflow-webserver airflow db reset  # ⚠️ careful - resets ALL

# Atau lebih safe - clear specific DAG:
docker-compose exec airflow-webserver airflow dags delete lakehouse_local_pipeline
```

### Test Scenarios:

**Test 1: Scheduled Run**
```bash
# Trigger via CLI
docker-compose exec airflow-webserver \
  airflow dags trigger lakehouse_local_pipeline

# Monitor logs
docker-compose logs -f airflow-scheduler

# Expected: ingest_to_bronze → bronze_to_silver → transform_to_silver_gold → backup_to_hdfs
```

**Test 2: Manual Trigger (simulating upload)
```bash
# Trigger dengan conf file_path
docker-compose exec airflow-webserver \
  airflow dags trigger lakehouse_local_pipeline \
  --conf '{"file_path": "general/sample.csv"}'

# Monitor
docker-compose logs -f airflow-scheduler
```

**Test 3: Verify MinIO**
```bash
# Check if data ada di silver layer
# http://localhost:9001 → lakehouse → silver folder
```

---

## 📊 Expected Behavior After Fix

### ✓ Scheduled Run (Default)
```
[10:59] ingest_to_bronze RUNNING → SUCCESS
[11:00] bronze_to_silver RUNNING → SUCCESS  
[11:01] transform_to_silver_gold RUNNING → SUCCESS
[11:02] backup_to_hdfs RUNNING → SUCCESS
[11:03] DagRun state = SUCCESS ✓
```

### ✓ Triggered Run (dari Upload)
```
[11:20] Upload file → trigger DAG dengan conf
[11:21] ingest_to_bronze SKIPPED (not in conf flow)
[11:21] bronze_to_silver RUNNING → SUCCESS
[11:22] transform_to_silver_gold RUNNING → SUCCESS
[11:23] backup_to_hdfs RUNNING → SUCCESS
[11:24] DagRun state = SUCCESS ✓
```

---

## 📝 Key Takeaways

| Issue | Root Cause | Solution |
|-------|-----------|----------|
| Status Mismatch (success→failed) | Circular/conflicting dependency | Simplify pipeline chain |
| Deprecated Trigger Rule | Airflow 2.6+ removed old rule | Update to NONE_FAILED_MIN_ONE_SUCCESS |
| DAG Deactivation | Invalid DAG syntax | Fix dependency logic |
| Akses MinIO | Path conflict | Use dynamic file_path from conf |

---

## 🚀 Next Steps

1. ✅ Simpan perubahan DAG
2. Restart Airflow Scheduler:
   ```bash
   docker-compose restart airflow-scheduler
   ```

3. Wait sampai DAG re-parsed (~30 sec)

4. Test scheduled run via UI atau CLI

5. Monitor logs untuk verify state=SUCCESS

6. Upload file via web API untuk test triggered flow

---

## 📖 Files Modified

- **lakehouse_pipeline.py**
  - ✓ Update trigger rule (deprecated)
  - ✓ Simplify pipeline dependency
  - ✓ Add clear documentation

---

## ⚠️ Common Issues After Applying Fix

### Issue: DAG still shows as failed
- **Solution**: `docker-compose restart airflow-scheduler`
- **Reason**: Scheduler needs to re-parse DAG

### Issue: bronze_to_silver task missing
- **Solution**: Verify DAG file has no syntax error
- Debug: `docker-compose exec airflow-webserver airflow dags list`

### Issue: File not found di MinIO
- **Solution**: Check if file path di log sesuai dengan actual path
- Debug: `docker-compose logs -f spark-master`

---

Sekarang DAG seharusnya **state=SUCCESS** untuk semua runs! 🎉
