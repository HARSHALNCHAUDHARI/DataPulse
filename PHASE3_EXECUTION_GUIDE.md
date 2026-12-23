# DataPulse - Pending Milestones Implementation Pack

This patch completes the remaining implementation work for quality scoring,
controlled-error evaluation, Spark/Pandas benchmarking and dashboard display.
It preserves the existing project structure and does not include or replace the
raw NYC TLC Parquet dataset.

## What changed

1. **Quality scoring v3** (`src/quality_scoring_engine.py`)
   - Four configurable dimensions: completeness, uniqueness, validity and consistency.
   - Default weights are equal at 25% each in `config/quality_scoring.json`.
   - Column score is a weighted average of applicable, evidence-backed dimensions.
   - Dataset score is the arithmetic mean of column scores, matching the project presentation.
   - Composite-key uniqueness is explicitly labelled as a shared key-constraint score on key-member columns, not individual-column uniqueness.
   - Dimensions without defensible column evidence are marked not applicable and weights are renormalised.
   - WAV match/request is excluded until the official TLC business meaning is confirmed.

2. **Before/after cleaning v3** (`src/before_after_cleaning_analysis.py`)
   - Rescores the raw and cleaned Parquet datasets using the same v3 column scoring rules.
   - Keeps both datasets read-only.
   - Reconciles the raw score with the saved v3 scoring report.

3. **Controlled error evaluation** (`src/injected_error_evaluation.py`)
   - Creates a separate synthetic Spark DataFrame with 2,000 rows.
   - Injects five classes: missing values, invalid categorical format, wrong numeric type, statistical outliers and duplicate keys.
   - Uses explicit row-level ground truth and calculates TP, FP, FN, TN, precision, recall, F1 and accuracy.
   - Does not read or modify production Parquet data.

4. **Spark vs Pandas benchmark** (`src/spark_pandas_benchmark.py`)
   - Tests 100K, 1M and 10M rows by default, with three timed repetitions per size.
   - Creates a deterministic temporary Parquet sample with PyArrow and makes both engines read the exact same sample.
   - Reports median read/count and aggregation times, environment and process-tree RSS snapshots.
   - Temporary samples are deleted automatically. The raw dataset remains read-only.

5. **Dashboard page** (`dashboard/pages/6_Quality_Scoring_Evaluation.py`)
   - Displays overall and dimension scores, column-level score breakdowns, cleaning impact, error-evaluation metrics, benchmark results and rule audit.
   - It is an additional Streamlit page; the existing dashboard home and pages are not replaced.

## Windows PowerShell execution

Open PowerShell and activate the existing DataPulse environment:

```powershell
cd C:\Harshal\Project\DataPulse
.\.venv\Scripts\Activate.ps1

# Keep the Hadoop settings in this terminal session for Spark jobs.
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "C:\hadoop\bin;$env:PATH"
$env:JAVA_TOOL_OPTIONS = "-Dhadoop.home.dir=C:\hadoop"
```

Install only if one of these optional benchmark dependencies is missing:

```powershell
python -m pip install pyarrow psutil
```

Run the new scoring version first, then the matching before/after comparison:

```powershell
python .\src\quality_scoring_engine.py
python .\src\before_after_cleaning_analysis.py
```

Run controlled error evaluation:

```powershell
python .\src\injected_error_evaluation.py
```

Run the benchmark (three repetitions per size):

```powershell
python .\src\spark_pandas_benchmark.py
```

For a quicker smoke benchmark only, use:

```powershell
python .\src\spark_pandas_benchmark.py --repeats 1 --sizes 100000
```

Start the existing dashboard:

```powershell
streamlit run .\dashboard\app.py
```

The new page appears in Streamlit's multipage navigation as **Quality Scoring Evaluation**.

## New/updated report outputs

- `reports/quality_score_report.json` (v3 schema)
- `reports/before_after_cleaning_report.json` (v3 comparable scoring)
- `reports/injected_error_evaluation.json`
- `reports/spark_pandas_benchmark.json`

## Important interpretation notes

- A quality score is an explainable operational indicator, not a probability of correctness.
- The v3 dataset score follows the presentation: mean of column scores. It is not directly comparable to the earlier v2 weighted dataset-dimension score; the report version and methodology must accompany any score shown in the presentation.
- A column only receives a dimension when there is defensible column-level evidence. For example, composite-key uniqueness is shared across the configured key columns; it is not claimed that each key field is individually unique.
- The WAV relationship remains excluded from automatic consistency penalties until the official TLC field definition is checked.
- Injected-error precision/recall/F1 describes the five synthetic detectors and is not a claim about detection performance on naturally occurring TLC defects.
- Benchmark results are hardware-, runtime- and workload-specific. Report the captured environment and medians; do not generalise them as universal Spark/Pandas performance claims.
- No cleaning rerun is needed: the cleaned Parquet output already exists. The before/after script only reads it.
