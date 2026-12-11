from os import PathLike
from typing import Union

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window, WindowSpec


SECONDS_PER_HOUR = 3600

# A ride is the chronological sequence of records of one (customer, vehicle, driver).
RIDE_COLUMNS = ("customer_id", "vehicle_id", "driver_id")
TIME_COLUMN = "timespan"

TRACKING_SCHEMA = T.StructType(
    [
        T.StructField("customer_id", T.LongType()),
        T.StructField("vehicle_id", T.LongType()),
        T.StructField("driver_id", T.LongType()),
        T.StructField("location_x", T.DoubleType()),
        T.StructField("location_y", T.DoubleType()),
        T.StructField("timespan", T.LongType()),
        T.StructField("speed_limit", T.LongType()),
        T.StructField("will_be_speeding", T.BooleanType()),
    ]
)

# Helper columns built by detect_speeding_events and dropped from its output.
_HELPER_COLUMNS = (
    "prev_x",
    "prev_y",
    "prev_timespan",
    "distance_km",
    "time_hours",
    "speed",
)


def get_spark() -> SparkSession:
    """Returns the active SparkSession, creating a local one when there is none."""
    return (
        SparkSession.builder.master("local[*]")
        .appName("Speeding detector")
        .getOrCreate()
    )


def load_tracking(tracking_path: Union[str, PathLike]) -> DataFrame:
    """Loads tracking logs (JSON Lines) with an explicit schema."""
    return get_spark().read.schema(TRACKING_SCHEMA).json(str(tracking_path))


def get_same_ride() -> WindowSpec:
    """Window over one ride, ordered chronologically."""
    return Window.partitionBy(*RIDE_COLUMNS).orderBy(TIME_COLUMN)


def add_previous_location_and_time(logs: DataFrame, window: WindowSpec) -> DataFrame:
    """Adds the location and time of the previous record of the same ride."""
    return (
        logs.withColumn("prev_x", F.lag("location_x").over(window))
        .withColumn("prev_y", F.lag("location_y").over(window))
        .withColumn("prev_timespan", F.lag(TIME_COLUMN).over(window))
    )


def calculate_distance(logs: DataFrame) -> DataFrame:
    """Euclidean distance (km) between the current and the previous location."""
    return logs.withColumn(
        "distance_km",
        F.sqrt(
            F.pow(F.col("location_x") - F.col("prev_x"), 2)
            + F.pow(F.col("location_y") - F.col("prev_y"), 2)
        ),
    )


def calculate_time_delta(logs: DataFrame) -> DataFrame:
    """Time (hours) between the current and the previous record."""
    return logs.withColumn(
        "time_hours",
        (F.col(TIME_COLUMN) - F.col("prev_timespan")) / F.lit(SECONDS_PER_HOUR),
    )


def calculate_speed(logs: DataFrame) -> DataFrame:
    """Average speed (km/h) between the previous and the current record.

    A zero or negative time delta gives no speed (null) instead of a
    division by zero.
    """
    return logs.withColumn(
        "speed",
        F.when(
            F.col("time_hours") > 0, F.col("distance_km") / F.col("time_hours")
        ),
    )


def detect_speeding_events(logs: DataFrame) -> DataFrame:
    """Adds `is_speeding`: whether the vehicle drove faster than the current
    record's speed limit between the previous record and this one.

    The first record of a ride has no previous record, so it gets null.
    """
    window = get_same_ride()
    with_speed = calculate_speed(
        calculate_time_delta(
            calculate_distance(add_previous_location_and_time(logs, window))
        )
    )
    return with_speed.withColumn(
        "is_speeding", F.col("speed") > F.col("speed_limit")
    ).drop(*_HELPER_COLUMNS)


def predict_speeding_event(
    logs_with_speeding: DataFrame, prediction_horizon: int
) -> DataFrame:
    """Adds `actually_speeding`: whether a speeding event happens in the next
    `prediction_horizon` records of the same ride (the current one excluded).

    The last record of a ride has no future records, so it gets null.
    """
    if (
        isinstance(prediction_horizon, bool)
        or not isinstance(prediction_horizon, int)
        or prediction_horizon < 1
    ):
        raise ValueError(
            f"prediction_horizon must be a positive integer, got {prediction_horizon!r}"
        )
    next_records = get_same_ride().rowsBetween(1, prediction_horizon)
    return logs_with_speeding.withColumn(
        "actually_speeding", F.max("is_speeding").over(next_records)
    )


if __name__ == "__main__":
    logs = load_tracking("test/resources/sample.jsonl")
    logs.printSchema()

    speeding = detect_speeding_events(logs)
    speeding.show(n=50)

    predictions = predict_speeding_event(speeding, prediction_horizon=10)
    predictions.show(n=50)
