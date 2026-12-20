"""Behavioural features computed over silver transactions."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .config import NIGHT_END_HOUR, NIGHT_START_HOUR, VELOCITY_WINDOW_SECONDS

EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1: F.Column, lon1: F.Column, lat2: F.Column, lon2: F.Column) -> F.Column:
    p1, p2 = F.radians(lat1), F.radians(lat2)
    dphi = p2 - p1
    dlmb = F.radians(lon2) - F.radians(lon1)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dlmb / 2) ** 2
    return F.lit(2 * EARTH_RADIUS_KM) * F.asin(F.sqrt(a))


def add_velocity(df: DataFrame, window_seconds: int = VELOCITY_WINDOW_SECONDS) -> DataFrame:
    """Number of transactions on the same card in the trailing window (incl. current)."""
    w = (
        Window.partitionBy("card_id")
        .orderBy(F.col("event_time").cast("long"))
        .rangeBetween(-window_seconds, 0)
    )
    return df.withColumn("txn_count_window", F.count("transaction_id").over(w))


def add_amount_deviation(df: DataFrame) -> DataFrame:
    """Z-score of amount against the customer's own history (rows before this one)."""
    w = Window.partitionBy("customer_id").orderBy("event_time").rowsBetween(Window.unboundedPreceding, -1)
    mean = F.avg("amount").over(w)
    std = F.stddev_samp("amount").over(w)
    z = F.when(std.isNull() | (std == 0), F.lit(0.0)).otherwise((F.col("amount") - mean) / std)
    return df.withColumn("amount_zscore", F.coalesce(z, F.lit(0.0)))


def add_travel_speed(df: DataFrame) -> DataFrame:
    """Implied speed between consecutive transactions on a card."""
    w = Window.partitionBy("card_id").orderBy("event_time")
    prev_lat = F.lag("latitude").over(w)
    prev_lon = F.lag("longitude").over(w)
    prev_ts = F.lag("event_time").over(w)
    dist = haversine_km(prev_lat, prev_lon, F.col("latitude"), F.col("longitude"))
    hours = (F.col("event_time").cast("long") - prev_ts.cast("long")) / 3600.0
    speed = F.when(hours > 0, dist / hours).otherwise(F.lit(None))
    return df.withColumn("implied_speed_kmh", F.coalesce(speed, F.lit(0.0)))


def add_time_flags(df: DataFrame) -> DataFrame:
    hour = F.hour("event_time")
    is_night = (hour >= NIGHT_START_HOUR) & (hour < NIGHT_END_HOUR)
    return df.withColumn("txn_hour", hour).withColumn("is_night", is_night.cast("int"))


def build_features(df: DataFrame) -> DataFrame:
    return add_time_flags(add_travel_speed(add_amount_deviation(add_velocity(df))))
