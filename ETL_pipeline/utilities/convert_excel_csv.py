import subprocess
import sys

try:
    import openpyxl
except ImportError:
    subprocess.check_call([sys.executable, "-m", "pip", "install", "openpyxl"])

import pandas as pd
import os
import csv

RAW_XLSX_PATH = "/Volumes/ecommerce/default/customers/excel_raw"
CONVERTED_CSV_PATH = "/Volumes/ecommerce/default/customers/csv_raw"


def sanitize_dataframe(pdf: pd.DataFrame) -> pd.DataFrame:
    """Collapse embedded newlines/carriage returns in ALL string columns,
    so every record is guaranteed to be exactly one physical CSV line."""
    str_cols = pdf.select_dtypes(include="object").columns
    for col in str_cols:
        pdf[col] = (
            pdf[col]
            .astype(str)
            .str.replace(r"\r\n|\r|\n", ", ", regex=True)  # collapse any newline style
            .str.replace(r",\s*,", ",", regex=True)         # avoid double commas if trailing
            .str.strip(", ")
            .replace("nan", "")   # astype(str) turns real NaN into the string "nan" -- undo that
        )
    return pdf


def convert_new_excel_to_csv():
    processed_log_path = f"{CONVERTED_CSV_PATH}/_processed_files.txt"
    already_processed = set()
    if os.path.exists(processed_log_path):
        with open(processed_log_path) as f:
            already_processed = set(f.read().splitlines())

    for fname in os.listdir(RAW_XLSX_PATH):
        if not fname.endswith(".xlsx") or fname in already_processed:
            continue

        full_path = os.path.join(RAW_XLSX_PATH, fname)
        xls = pd.ExcelFile(full_path)

        for sheet_name in xls.sheet_names:
            pdf = xls.parse(sheet_name=sheet_name)

            pdf = sanitize_dataframe(pdf)   # <-- the actual fix

            base_name = fname.replace(".xlsx", "")
            out_name = f"{base_name}__{sheet_name}.csv"
            pdf.to_csv(
                os.path.join(CONVERTED_CSV_PATH, out_name),
                index=False,
                quoting=csv.QUOTE_MINIMAL,   # explicit, though this is the default
            )

        with open(processed_log_path, "a") as f:
            f.write(fname + "\n")


convert_new_excel_to_csv()