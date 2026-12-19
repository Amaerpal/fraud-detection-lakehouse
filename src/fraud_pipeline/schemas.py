"""Explicit schemas. Bronze never infers types so schema drift is visible."""

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

# Raw landing schema: everything arrives as text from the payment gateway.
RAW_TRANSACTION_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType()),
        StructField("card_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("merchant_id", StringType()),
        StructField("merchant_category", StringType()),
        StructField("amount", StringType()),
        StructField("currency", StringType()),
        StructField("event_time", StringType()),
        StructField("channel", StringType()),
        StructField("country", StringType()),
        StructField("latitude", StringType()),
        StructField("longitude", StringType()),
        StructField("is_fraud_label", StringType()),
    ]
)

SILVER_NUMERIC = {"amount": DoubleType(), "latitude": DoubleType(), "longitude": DoubleType()}

VALID_CHANNELS = ["POS", "ECOM", "ATM", "MOBILE"]
VALID_CURRENCIES = ["USD", "EUR", "GBP", "INR"]
