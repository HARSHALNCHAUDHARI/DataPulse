# DataPulse - Conservative, non-destructive PySpark cleaning pipeline.
# Raw Parquet is never overwritten. The cleaned output is written separately.
import json, argparse
from pathlib import Path
from datetime import datetime, timezone
from pyspark.sql import functions as F
from spark_session import get_spark_session
ROOT=Path(__file__).resolve().parents[1]
RAW=ROOT/'data'/'raw'/'fhvhv_tripdata_2026-10.parquet'
OUT=ROOT/'data'/'processed'/'fhvhv_tripdata_2026-10_cleaned'
REPORT=ROOT/'reports'/'cleaning_report.json'
def main():
    parser=argparse.ArgumentParser(); parser.add_argument('--input',default=str(RAW)); parser.add_argument('--output',default=str(OUT)); args=parser.parse_args()
    spark=get_spark_session()
    try:
        df=spark.read.parquet(args.input); before=df.count(); original_cols=df.columns
        # Remove exact duplicate rows only; current baseline reports zero exact duplicates.
        dedup=df.dropDuplicates(); after_dedup=dedup.count()
        # Standardise whitespace and case only for known Y/N categorical flags.
        flags=['shared_request_flag','shared_match_flag','access_a_ride_flag','wav_request_flag','wav_match_flag']
        cleaned=dedup
        for c in flags:
            if c in cleaned.columns:
                cleaned=cleaned.withColumn(c,F.when(F.col(c).isNull(),None).otherwise(F.upper(F.trim(F.col(c).cast('string')))))
        # Null clearly impossible negative physical quantities/durations; preserve financial negatives for review.
        for c in ['trip_miles','trip_time']:
            if c in cleaned.columns: cleaned=cleaned.withColumn(c,F.when(F.col(c)<0,None).otherwise(F.col(c)))
        # Keep zero values, negative fare/payment and timestamp anomalies unchanged: domain review is required.
        final_count=cleaned.count(); out=Path(args.output); out.parent.mkdir(parents=True,exist_ok=True)
        cleaned.write.mode('overwrite').parquet(str(out))
        report={'report_name':'DataPulse Cleaning Report','generated_at_utc':datetime.now(timezone.utc).isoformat(),'input':str(args.input),'output':str(out),'raw_data_overwritten':False,'records_before':before,'records_after_exact_deduplication':after_dedup,'records_after_cleaning':final_count,'exact_duplicate_rows_removed':before-after_dedup,'negative_trip_miles_or_time_set_null':'Only values below zero; zero values retained for investigation.','categorical_flags_standardised':flags,'financial_negative_values_preserved':True,'timestamp_anomalies_preserved':True,'cleaning_policy':'Conservative transformations only. Potential business-rule anomalies are preserved rather than silently deleted.','status':'completed'}
        REPORT.write_text(json.dumps(report,indent=2),encoding='utf-8'); print(json.dumps(report,indent=2))
    finally: spark.stop()
if __name__=='__main__': main()
