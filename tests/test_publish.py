import datetime as dt

import pytest

from aq.publish import AnomalyCheckError, evaluate_anomaly


def test_evaluate_anomaly_skips_when_published_is_empty():
    evaluate_anomaly(candidate_count=144, candidate_max_ts=None, published_count=0, published_max_ts=None)


def test_evaluate_anomaly_passes_when_equal_or_larger():
    t1 = dt.datetime(2026, 11, 29, 23, 0, tzinfo=dt.timezone.utc)
    t2 = dt.datetime(2026, 11, 30, 23, 0, tzinfo=dt.timezone.utc)
    evaluate_anomaly(candidate_count=432, candidate_max_ts=t1, published_count=432, published_max_ts=t1)
    evaluate_anomaly(candidate_count=576, candidate_max_ts=t2, published_count=432, published_max_ts=t1)


def test_evaluate_anomaly_fails_when_count_shrinks():
    t1 = dt.datetime(2026, 11, 29, 23, 0, tzinfo=dt.timezone.utc)
    with pytest.raises(AnomalyCheckError, match="smaller than published"):
        evaluate_anomaly(candidate_count=144, candidate_max_ts=t1, published_count=432, published_max_ts=t1)


def test_evaluate_anomaly_fails_when_timestamp_regresses():
    t_old = dt.datetime(2026, 11, 28, 23, 0, tzinfo=dt.timezone.utc)
    t_new = dt.datetime(2026, 11, 29, 23, 0, tzinfo=dt.timezone.utc)
    with pytest.raises(AnomalyCheckError, match="older than published"):
        evaluate_anomaly(candidate_count=432, candidate_max_ts=t_old, published_count=432, published_max_ts=t_new)
