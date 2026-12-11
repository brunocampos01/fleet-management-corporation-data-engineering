import importlib.resources
import unittest

from pyspark import Row
from pyspark.sql import DataFrame
from pyspark.sql.window import WindowSpec

from app.detector import (
    SECONDS_PER_HOUR,
    TRACKING_SCHEMA,
    add_previous_location_and_time,
    calculate_distance,
    calculate_speed,
    calculate_time_delta,
    detect_speeding_events,
    get_same_ride,
    get_spark,
    load_tracking,
    predict_speeding_event,
)


def _record(ride, x, t, speed_limit=90, will_be_speeding=False):
    """One tracking record on ride `ride` (customer, vehicle and driver ids)."""
    customer_id, vehicle_id, driver_id = ride
    return (customer_id, vehicle_id, driver_id, float(x), 0.0, t, speed_limit,
            will_be_speeding)


def _logs(*records) -> DataFrame:
    return get_spark().createDataFrame(list(records), schema=TRACKING_SCHEMA)


class TestDetector(unittest.TestCase):
    TEST_TYPE = "test"
    DATA = "sample.jsonl"
    HORIZON = 10

    @classmethod
    def setUpClass(cls) -> None:
        cls.logs = cls._get_logs(cls.DATA).cache()
        cls.speeding_events = detect_speeding_events(cls.logs).cache()
        cls.predictions = predict_speeding_event(
            cls.speeding_events, cls.HORIZON
        ).cache()

    @classmethod
    def _get_logs(cls, filename: str) -> DataFrame:
        with importlib.resources.path(cls.TEST_TYPE, "resources") as p:
            return load_tracking(p / filename)

    def _first_row(self, df: DataFrame) -> Row:
        results = df.orderBy("timespan", "customer_id", "driver_id", "vehicle_id").collect()
        if not results:
            self.fail("Row not found.")
        return results[0]

    # Task 1

    def test_detect_speeding_events_adds_is_speeding_column(self):
        self.assertTrue("is_speeding" in self.speeding_events.columns)

    def test_detect_speeding_events_adds_only_is_speeding_column(self):
        self.assertEqual(
            self.speeding_events.columns, self.logs.columns + ["is_speeding"]
        )

    def test_detect_speeding_events_keeps_all_records(self):
        self.assertEqual(self.speeding_events.count(), self.logs.count())

    def test_detect_speeding_events_detects_valid_number_of_events(self):
        self.assertEqual(self.speeding_events.filter("is_speeding == True").count(), 1)

    def test_detect_speeding_events_detects_valid_speeding_event(self):
        event = self._first_row(self.speeding_events.filter("is_speeding == True"))
        self.assertAlmostEqual(event["location_x"], 65.1861835687)
        self.assertAlmostEqual(event["location_y"], 6.9766616674)

    def test_get_same_ride(self):
        self.assertIsInstance(get_same_ride(), WindowSpec)

    def test_helper_steps_add_their_columns(self):
        logs = add_previous_location_and_time(self.logs, get_same_ride())
        logs = calculate_distance(logs)
        logs = calculate_time_delta(logs)
        logs = calculate_speed(logs)
        for column in ("prev_x", "prev_y", "prev_timespan", "distance_km",
                       "time_hours", "speed"):
            self.assertIn(column, logs.columns)

    def test_speed_is_distance_over_time(self):
        ride = (1, 1, 1)
        logs = _logs(_record(ride, 0, 0), _record(ride, 50, SECONDS_PER_HOUR // 2))
        logs = add_previous_location_and_time(logs, get_same_ride())
        logs = calculate_speed(calculate_time_delta(calculate_distance(logs)))
        last = logs.orderBy("timespan").collect()[-1]
        self.assertAlmostEqual(last["distance_km"], 50.0)
        self.assertAlmostEqual(last["time_hours"], 0.5)
        self.assertAlmostEqual(last["speed"], 100.0)

    def test_first_record_of_a_ride_is_not_speeding(self):
        ride = (1, 1, 1)
        result = detect_speeding_events(
            _logs(_record(ride, 0, 0), _record(ride, 100, SECONDS_PER_HOUR))
        ).orderBy("timespan").collect()
        self.assertIsNone(result[0]["is_speeding"])
        self.assertTrue(result[1]["is_speeding"])

    def test_speeding_uses_current_record_speed_limit(self):
        ride = (1, 1, 1)
        result = detect_speeding_events(
            _logs(
                _record(ride, 0, 0, speed_limit=50),
                _record(ride, 80, SECONDS_PER_HOUR, speed_limit=90),
            )
        ).orderBy("timespan").collect()
        self.assertFalse(result[1]["is_speeding"])

    def test_zero_time_delta_does_not_fail(self):
        ride = (1, 1, 1)
        result = detect_speeding_events(
            _logs(_record(ride, 0, 0), _record(ride, 10, 0))
        ).collect()
        self.assertEqual(len(result), 2)

    def test_rides_are_not_mixed(self):
        # Two interleaved rides that each drive slowly; mixing them would
        # give a jump of 1000 km in one hour.
        ride_a, ride_b = (1, 1, 1), (1, 2, 1)
        result = detect_speeding_events(
            _logs(
                _record(ride_a, 0, 0),
                _record(ride_b, 1000, 1800),
                _record(ride_a, 10, 3600),
                _record(ride_b, 1010, 5400),
            )
        )
        self.assertEqual(result.filter("is_speeding == True").count(), 0)

    # Task 2

    def test_predict_speeding_event_adds_actually_speeding_column(self):
        self.assertTrue("actually_speeding" in self.predictions.columns)

    def test_predict_speeding_event_finds_valid_number_of_valid_predictions(self):
        valid_predictions = (
            self.predictions.filter("will_be_speeding == True")
            .filter("actually_speeding == True")
            .count()
        )
        self.assertEqual(valid_predictions, 1)

    def test_predict_speeding_event_finds_valid_predictions(self):
        prediction = self._first_row(
            self.predictions.filter("will_be_speeding == True")
            .filter("actually_speeding == True")
        )
        self.assertAlmostEqual(prediction["location_x"], 50.0611120179)
        self.assertAlmostEqual(prediction["location_y"], -11.8692303161)

    def test_predict_speeding_event_finds_valid_number_of_invalid_predictions(self):
        invalid_predictions = (
            self.predictions.filter("will_be_speeding == True")
            .filter("actually_speeding == False")
            .count()
        )
        self.assertEqual(invalid_predictions, 1)

    def test_predict_speeding_event_finds_invalid_predictions(self):
        prediction = self._first_row(
            self.predictions.filter("will_be_speeding == True")
            .filter("actually_speeding == False")
        )
        self.assertAlmostEqual(prediction["location_x"], 123.2485672195)
        self.assertAlmostEqual(prediction["location_y"], 91.7736567415)

    def test_prediction_horizon_looks_only_at_next_records(self):
        ride = (1, 1, 1)
        # Speeding happens only between record 2 and record 3.
        logs = detect_speeding_events(
            _logs(
                _record(ride, 0, 0),
                _record(ride, 10, 3600),
                _record(ride, 20, 7200),
                _record(ride, 220, 10800),
                _record(ride, 230, 14400),
            )
        )
        result = [
            row["actually_speeding"]
            for row in predict_speeding_event(logs, 2).orderBy("timespan").collect()
        ]
        self.assertEqual(result, [False, True, True, False, None])

    def test_prediction_horizon_must_be_positive_integer(self):
        for horizon in (0, -1, 1.5, True, "10"):
            with self.subTest(horizon=horizon):
                with self.assertRaises(ValueError):
                    predict_speeding_event(self.speeding_events, horizon)
