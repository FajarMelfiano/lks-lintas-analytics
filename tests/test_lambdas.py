import base64
import json

import pytest

from conftest import load

validate = load("validate", "lambda/validate-input/app.py")
stream = load("stream", "lambda/stream-processor/app.py")
loader = load("loader", "lambda/load-redshift/app.py")
api = load("api", "lambda/analytics-api/app.py")


def test_header_check():
    assert validate.check_header(",".join(validate.EXPECTED_HEADER)) == []
    assert validate.check_header("tap_id,card_id") != []


def test_validate_rejects_wrong_prefix():
    with pytest.raises(validate.InputValidationError):
        validate.lambda_handler({"bucket": "b", "key": "raw/reference/routes.csv", "emr_cluster_id": "j-1"}, None)


def test_stream_aggregate():
    events = [
        {"route_id": "K1", "tap_time": "2026-11-03 07:10:00", "tap_type": "IN", "amount": "5000", "card_id": "C1"},
        {"route_id": "K1", "tap_time": "2026-11-03 07:40:00", "tap_type": "OUT", "amount": "0", "card_id": "C1"},
        {"route_id": "K1", "tap_time": "2026-11-03 07:50:00", "tap_type": "IN", "amount": "-5", "card_id": "C2"},
    ]
    agg = stream.aggregate(events)
    a = agg[("K1", "2026-11-03T07")]
    assert (a["taps_in"], a["taps_out"], a["revenue"]) == (2, 1, 5000)


def test_stream_bad_record_reported(monkeypatch):
    class FakeTable:
        def update_item(self, **kw):
            pass

    class FakeRes:
        def Table(self, name):
            return FakeTable()

    monkeypatch.setattr(stream.boto3, "resource", lambda *a, **k: FakeRes())
    good = base64.b64encode(json.dumps({"route_id": "K2", "tap_time": "2026-11-03 08:00:00", "tap_type": "IN",
                                        "amount": 2000}).encode()).decode()
    event = {"Records": [{"kinesis": {"data": good, "sequenceNumber": "1"}},
                         {"kinesis": {"data": "bm90IGpzb24=", "sequenceNumber": "2"}}]}
    assert stream.lambda_handler(event, None) == {"batchItemFailures": [{"itemIdentifier": "2"}]}


def test_redshift_statements():
    stmts = loader.build_statements("bkt", "arn:aws:iam::1:role/LabRole")
    assert sum(s.startswith("COPY") for s in stmts) == 4
    assert "FORMAT AS PARQUET" in stmts[1]


def test_api_health_and_validation():
    assert api.lambda_handler({"httpMethod": "GET", "resource": "/health"}, None)["statusCode"] == 200
    bad = {"httpMethod": "GET", "resource": "/analytics/od", "queryStringParameters": {"route_id": "X'; DROP"}}
    assert api.lambda_handler(bad, None)["statusCode"] == 400
    assert api.lambda_handler({"httpMethod": "GET", "resource": "/nope"}, None)["statusCode"] == 404
