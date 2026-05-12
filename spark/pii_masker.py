# Automated Hashing Utility masking sensitive Columns (email, phone, etc.)
from pyspark.sql.functions import col, sha2

def mask_pii_columns(df, columns_to_mask):
    masked_df = df
    for column in columns_to_mask:
        if column in df.columns:
            masked_df = masked_df.withColumn(
                column, 
                sha2(col(column).cast("string"), 256)
            )
    return masked_df
 # clean code
# assert tests
# inline docs
# style imports
# clean logging # clean code