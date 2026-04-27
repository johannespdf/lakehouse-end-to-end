# Test Suite

## Test Categories

1. **test_aqe_features.py** - Test AQE-specific features
   - Skew Join Optimization
   - Dynamic Partition Pruning
   - Coalesce Partitions
   - Local Shuffle Reader

2. **test_medallion_pipeline.py** - Test medallion architecture
   - Bronze layer ingestion
   - Silver layer transformation
   - Gold layer aggregation
   - Data quality checks

## Cara Menjalankan

```bash
pytest tests/ -v
pytest tests/test_aqe_features.py
pytest tests/test_medallion_pipeline.py
```
