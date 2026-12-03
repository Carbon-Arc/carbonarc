import json
import time

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from pyarrow import flight

from carbonarc import CarbonArcClient
from carbonarc.explorer import ExplorerAPIClient
from carbonarc.utils.exceptions import (
    AuthenticationError,
    CarbonArcException,
    ForbiddenError,
    InvalidConfigurationError,
)

FRAMEWORK_ID = "3f2c8a3e-1b7d-4c55-9f0e-2a6d8b1c4e90"
ROWS = pa.table({"date": ["2026-11-01", "2026-11-02"], "value": [1.5, 2.5]})


class _RecordHeaders(flight.ServerMiddlewareFactory):
    def __init__(self, seen):
        self.seen = seen

    def start_call(self, info, headers):
        self.seen.append(headers.get("authorization"))


class FakePlane(flight.FlightServerBase):
    """Stands in for power-api's Flight server: one ticket per pull, and
    configurable UNAVAILABLE answers, rejected tickets, a refusal for every
    GetFlightInfo and a slow stream."""

    def __init__(
        self, busy_info_calls=0, rejected_tickets=0, info_error=None, stream_delay=0
    ):
        self.auth_headers = []
        super().__init__(
            "grpc://127.0.0.1:0",
            middleware={"auth": _RecordHeaders(self.auth_headers)},
        )
        self.busy_info_calls = busy_info_calls
        self.rejected_tickets = rejected_tickets
        self.info_error = info_error
        self.stream_delay = stream_delay
        self.descriptors = []
        self.info_calls = 0
        self.tickets_issued = 0

    def get_flight_info(self, context, descriptor):
        self.info_calls += 1
        self.descriptors.append(json.loads(descriptor.command))
        if self.info_error:
            raise self.info_error
        if self.busy_info_calls:
            self.busy_info_calls -= 1
            raise flight.FlightUnavailableError("admission gate timed out")
        self.tickets_issued += 1
        ticket = flight.Ticket(f"ticket-{self.tickets_issued}".encode())
        return flight.FlightInfo(
            ROWS.schema, descriptor, [flight.FlightEndpoint(ticket, [])], -1, -1
        )

    def do_get(self, context, ticket):
        if self.rejected_tickets:
            self.rejected_tickets -= 1
            raise flight.FlightUnauthenticatedError("ticket expired")
        if self.stream_delay:
            time.sleep(self.stream_delay)
        return flight.RecordBatchStream(ROWS)


@pytest.fixture
def no_sleep(mocker):
    return mocker.patch("carbonarc.explorer.time.sleep")


def _client(plane, **kwargs):
    return CarbonArcClient(
        token="test-token", flight_location=f"grpc://127.0.0.1:{plane.port}", **kwargs
    )


def test_arrow_pull_sends_token_and_framework_descriptor():
    with FakePlane() as plane:
        table = _client(plane).explorer.get_framework_data(
            FRAMEWORK_ID, data_type="arrow"
        )

    assert table.equals(ROWS)
    assert plane.descriptors == [{"framework_id": FRAMEWORK_ID}]
    assert plane.auth_headers == [["Bearer test-token"], ["Bearer test-token"]]


def test_polars_pull_returns_the_same_rows():
    with FakePlane() as plane:
        frame = _client(plane).explorer.get_framework_data(
            FRAMEWORK_ID, data_type="polars"
        )

    assert isinstance(frame, pl.DataFrame)
    assert frame.equals(pl.from_arrow(ROWS))


def test_busy_plane_is_retried_with_backoff(no_sleep):
    with FakePlane(busy_info_calls=2) as plane:
        table = _client(plane).explorer.get_framework_data(
            FRAMEWORK_ID, data_type="arrow"
        )

    assert table.equals(ROWS)
    assert plane.info_calls == 3
    assert [c.args[0] for c in no_sleep.call_args_list] == [2.0, 4.0]


def test_busy_plane_gives_up_after_three_attempts(no_sleep):
    with FakePlane(busy_info_calls=3) as plane:
        with pytest.raises(flight.FlightUnavailableError):
            _client(plane).explorer.get_framework_data(FRAMEWORK_ID, data_type="arrow")

    assert plane.info_calls == 3


def test_rejected_ticket_gets_one_fresh_ticket():
    with FakePlane(rejected_tickets=1) as plane:
        table = _client(plane).explorer.get_framework_data(
            FRAMEWORK_ID, data_type="arrow"
        )

    assert table.equals(ROWS)
    assert plane.tickets_issued == 2


def test_ticket_rejected_twice_raises_authentication_error():
    with FakePlane(rejected_tickets=2) as plane:
        with pytest.raises(AuthenticationError) as raised:
            _client(plane).explorer.get_framework_data(FRAMEWORK_ID, data_type="arrow")

    assert raised.value.status_code == 401
    assert plane.tickets_issued == 2


def test_framework_not_bought_raises_forbidden_without_retrying(no_sleep):
    refusal = flight.FlightUnauthorizedError("Principal is not entitled to framework")
    with FakePlane(info_error=refusal) as plane:
        with pytest.raises(ForbiddenError, match="not entitled") as raised:
            _client(plane).explorer.get_framework_data(FRAMEWORK_ID, data_type="arrow")

    assert raised.value.status_code == 403
    assert plane.info_calls == 1
    no_sleep.assert_not_called()


def test_stale_framework_raises_carbonarc_exception():
    stale = flight.FlightServerError("Data is out of date; repurchase the framework")
    with FakePlane(info_error=stale) as plane:
        with pytest.raises(CarbonArcException, match="out of date"):
            _client(plane).explorer.get_framework_data(FRAMEWORK_ID, data_type="arrow")


def test_unreachable_flight_location_fails_without_backoff(no_sleep):
    client = CarbonArcClient(token="test-token", flight_location="grpc://127.0.0.1:1")

    with pytest.raises(flight.FlightUnavailableError, match="failed to connect"):
        client.explorer.get_framework_data(FRAMEWORK_ID, data_type="arrow")

    no_sleep.assert_not_called()


def test_slow_stream_stops_at_the_timeout():
    with FakePlane(stream_delay=2) as plane:
        with pytest.raises(flight.FlightTimedOutError):
            _client(plane, flight_timeout_seconds=0.5).explorer.get_framework_data(
                FRAMEWORK_ID, data_type="arrow"
            )


def test_arrow_pulls_go_to_prod_flight_by_default():
    prod = "grpc+tls://api-flight.carbonarc.co:443"

    assert CarbonArcClient(token="test-token").explorer.flight_location == prod
    assert ExplorerAPIClient(token="test-token").flight_location == prod


def test_arrow_without_flight_location_says_what_to_set():
    client = CarbonArcClient(token="test-token", flight_location=None)

    with pytest.raises(InvalidConfigurationError, match="flight_location"):
        client.explorer.get_framework_data(FRAMEWORK_ID, data_type="arrow")


def test_dataframe_still_goes_over_http(mocker):
    client = CarbonArcClient(token="test-token", flight_location="grpc://unused:1")
    get = mocker.patch.object(
        client.explorer, "_get", return_value={"data": {"value": [1.5]}}
    )
    connect = mocker.patch("pyarrow.flight.connect")

    frame = client.explorer.get_framework_data(FRAMEWORK_ID, data_type="dataframe")

    assert frame.equals(pd.DataFrame({"value": [1.5]}))
    assert get.call_args.args[0].startswith(
        f"https://api.carbonarc.co/v2/framework/{FRAMEWORK_ID}/data?fetch_all=true"
    )
    connect.assert_not_called()
