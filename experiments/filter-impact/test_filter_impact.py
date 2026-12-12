"""Run with an editable install and the packaged local Kafka Streams runner."""

from run import compare


def test_starter_change():
    report = compare(100, 200).splitlines()
    assert "Declared consumer: fraud_app (owner: payments-team)" in report
    assert "Emitted 4 -> 2 of 7 synthetic inputs | offline only" in report
    assert "Removed: large-paid, paid-199" in report
    assert "Added: -" in report
    assert "Retained: paid-200, paid-250" in report
    assert "Excluded by both: small-paid, large-unpaid, unknown-amount" in report


def test_lowering_threshold_adds_outputs():
    report = compare(200, 100).splitlines()
    assert "Added: large-paid, paid-199" in report
    assert "Removed: -" in report


def test_unchanged_threshold():
    report = compare(200, 200).splitlines()
    assert "Added: -" in report
    assert "Removed: -" in report
    assert "Retained: paid-200, paid-250" in report
