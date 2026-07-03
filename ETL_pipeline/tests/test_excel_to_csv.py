import sys
import pytest
from pyspark.sql import functions as F
from pathlib import Path

# Add the utilities directory to sys.path so we can import convert_excel_csv
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "utilities"))

from convert_excel_csv import sanitize_dataframe

def test_sanitize_multiline_collapses_embedded_newlines(spark):
    df = spark.createDataFrame(
        [("001 Jones Ridges Suite 338\nJohnsonfort\nFL 95462",)], ["address"]
    )
    # Convert to pandas since sanitize_dataframe expects pandas DataFrame
    pdf = df.toPandas()
    result_pdf = sanitize_dataframe(pdf)
    result = result_pdf["address"].iloc[0]
    assert result == "001 Jones Ridges Suite 338, Johnsonfort, FL 95462"
    assert "\n" not in result
