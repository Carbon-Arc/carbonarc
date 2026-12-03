import pandas as pd
from typing import TYPE_CHECKING, Callable, Optional, Literal, Union, List, Dict, Any
import json
import logging
import time

from carbonarc.utils.timeseries import timeseries_response_to_pandas
from carbonarc.utils.client import BaseAPIClient
from carbonarc.utils.exceptions import (
    AuthenticationError,
    CarbonArcException,
    ForbiddenError,
    InvalidConfigurationError,
)
from carbonarc.utils.query_job import poll_job_to_completion

if TYPE_CHECKING:
    import polars as pl
    import pyarrow as pa  # type: ignore[import-untyped]
    from pyarrow import flight  # type: ignore[import-untyped]

logger = logging.getLogger(__name__)

# pyarrow's gRPC is C-core, which ignores the Go/Java window option names;
# lookahead_bytes is its per-stream receive window, and the Flight server
# accepts whatever the client advertises (Kevin's review, cake#10246).
_FLIGHT_STREAM_WINDOW_BYTES = 32 * 1024 * 1024
# The server's admission gate answers UNAVAILABLE when a pull waited too long
# for StarRocks capacity, which is worth retrying after a pause.
_FLIGHT_UNAVAILABLE_ATTEMPTS = 3
_FLIGHT_RETRY_BASE_SECONDS = 2.0
# Deadline per Flight call (DoGet covers the whole stream). Generous on
# purpose: the server can queue a pull for up to 180s before the query runs.
FLIGHT_TIMEOUT_SECONDS = 900.0
# Prod's Flight server, the counterpart of the default host. A client pointed
# at another environment's host has to pass that environment's Flight address.
FLIGHT_LOCATION = "grpc+tls://api-flight.carbonarc.co:443"


def _sent_by_flight_server(error: Exception) -> bool:
    # An UNAVAILABLE the server raised itself (admission queue, auth service
    # down) carries Arrow's status detail. A wrong flight_location, DNS or TLS
    # failure comes from gRPC without one and won't fix itself with a backoff.
    # Same format on pyarrow 14 and 25.
    return str(error).endswith("Detail: Unavailable")


class ExplorerAPIClient(BaseAPIClient):
    """Client for interacting with the Carbon Arc Builder API."""

    def __init__(
        self,
        token: str,
        host: str = "https://api.carbonarc.co",
        version: str = "v2",
        flight_location: Optional[str] = FLIGHT_LOCATION,
        flight_timeout_seconds: Optional[float] = FLIGHT_TIMEOUT_SECONDS,
    ):
        """
        Initialize BuilderAPIClient.

        Args:
            token: Authentication token for requests.
            host: Base URL of the Carbon Arc API.
            version: API version to use.
            flight_location: Address of the Arrow Flight server, used only by
                ``get_framework_data(data_type="arrow" | "polars")``. Defaults
                to prod's; pass your environment's when ``host`` isn't prod.
            flight_timeout_seconds: Deadline for each Flight call, including
                the whole data stream. None waits indefinitely.
        """
        super().__init__(token=token, host=host, version=version)
        self.base_framework_url = self._build_base_url("framework")
        self.base_query_jobs_url = self._build_base_url("query-jobs")
        self.flight_location = flight_location
        self.flight_timeout_seconds = flight_timeout_seconds

    def get_query_job(self, job_id: str) -> dict:
        """
        Check the live status of a query job.

        A request to any of this client's StarRocks-backed methods
        (:meth:`check_framework_quote`, :meth:`check_frameworks_quote`,
        :meth:`check_framework_price`, :meth:`collect_framework_filters`,
        :meth:`buy_frameworks`, :meth:`get_framework_data`) that queues
        behind other work reports its ``job_id`` to that method's own
        ``on_progress`` callback -- poll it independently with this method
        (e.g. from another thread, or after saving the id and coming back
        to it later) rather than only through that callback.

        Args:
            job_id: Job ID from a queued/running envelope.

        Returns:
            The live envelope: ``job_id``, ``state``
            ("queued"/"running"/"done"/"failed"/"cancelled"), ``position``
            (1-indexed place in the queue), ``eta_seconds``,
            ``queue_wait_ms``, ``is_heavy_query``, ``poll_after_ms``.
        """
        return self._get(f"{self.base_query_jobs_url}/{job_id}")

    def cancel_query_job(self, job_id: str) -> dict:
        """
        Cancel a queued or running query job.

        A no-op on an already-terminal job -- its existing envelope is
        returned as-is, since there's nothing left to stop.

        Args:
            job_id: Job ID to cancel.

        Returns:
            The job's envelope after the cancel attempt.
        """
        return self._delete(f"{self.base_query_jobs_url}/{job_id}")

    def build_framework(
        self,
        entities: Optional[Union[List[Dict], Dict, str]],
        insight: int,
        filters: Dict[str, Any],
        aggregate: Optional[Literal["sum", "mean", "count_distinct"]] = None,
        *,
        events: Optional[List[Dict]] = None,
    ) -> dict:
        """
        Build a framework payload for the API.

        Args:
            entities: List of entity dicts (with "carc_id" and "representation") or a
                representation string. Pass ``None`` for an event-only query (see
                ``events``). A representation string requests every entity of
                that type, and must be one of the insight's
                ``available_entity_representations`` (see
                ``client.ontology.get_entities_for_insight``); any other is
                refused when the framework is priced.
            insight: Insight ID.
            filters: Filters to apply.
            aggregate: Aggregation method ("sum", "mean", or "count_distinct").
            events: Optional list of event dicts, each with ``"event_id"`` (int)
                and ``"representation"`` (str, e.g. ``"entityeventp"``).
                Use ``client.ontology.get_event_types()`` to browse available
                representations and ``client.ontology.get_events()`` to find
                specific event IDs.

        Returns:
            Framework dictionary.
        """
        if not isinstance(insight, (int, str, dict)):
            raise InvalidConfigurationError(
                f"insight must be an int, str, or dict (got {type(insight).__name__}). "
                "build_framework(entities, insight, filters, aggregate=None, events=None) — "
                "check your argument order."
            )
        if aggregate is not None and aggregate not in ("sum", "mean", "count_distinct"):
            raise InvalidConfigurationError(
                f"aggregate must be 'sum', 'mean', 'count_distinct', or None (got {aggregate!r}). "
                "events is a keyword-only argument — pass it as events=... rather "
                "than positionally, e.g. build_framework(entities, insight, filters, events=my_events)."
            )
        framework: Dict[str, Any] = {
            "entities": self._clean_entities(entities),
            "insight": self._clean_insight(insight),
            "filters": filters,
            "aggregate": aggregate,
        }
        if events is not None:
            framework["events"] = self._clean_events(events)
        return framework

    def _validate_framework(self, framework: dict):
        """
        Validate a framework dictionary for required structure.

        Args:
            framework: Framework dictionary.

        Raises:
            InvalidConfigurationError: If the framework is invalid.
        """
        
        if not isinstance(framework, dict):
            raise InvalidConfigurationError("Framework must be a dictionary. Use build_framework().")
        framework["entities"] = self._clean_entities(framework.get("entities"))
        framework["insight"] = self._clean_insight(framework["insight"])
        entities = framework["entities"]
        if isinstance(entities, list):
            if not all(isinstance(entity, dict) for entity in entities):
                raise InvalidConfigurationError("Each entity in the list must be a dictionary.")
        elif isinstance(entities, dict):
            if entities.get("carc_name") != "*" or "representation" not in entities:
                raise InvalidConfigurationError(
                    "If entities is a dictionary, it must be of the form {'carc_name': '*', 'representation': ...}."
                )
        else:
            raise InvalidConfigurationError("Entities must be a list of dicts or a wildcard dictionary.")
        if not isinstance(framework["insight"], dict):
            raise InvalidConfigurationError("Insight must be a dictionary.")
        if "insight_id" not in framework["insight"]:
            raise InvalidConfigurationError("Insight must have an 'insight_id' key.")

        if "events" in framework and framework["events"] is not None:
            if not isinstance(framework["events"], list):
                raise InvalidConfigurationError("Events must be a list of dicts.")
            framework["events"] = self._clean_events(framework["events"])
            events = framework["events"]
            for event in events:
                if not isinstance(event, dict):
                    raise InvalidConfigurationError("Each event must be a dictionary.")
                has_event_id = event.get("event_id") is not None
                has_event_category_id = event.get("event_category_id") is not None
                if not has_event_id and not has_event_category_id:
                    raise InvalidConfigurationError(
                        "Each event must have a non-null 'event_id' or 'event_category_id'."
                    )
                if "representation" not in event:
                    raise InvalidConfigurationError("Each event must have a 'representation' key.")

        has_entities = bool(entities) if isinstance(entities, list) else entities is not None
        has_events = bool(framework.get("events"))
        if not has_entities and not has_events:
            raise InvalidConfigurationError("Framework must have at least one entity or event.")

        return framework
        
    @staticmethod
    def _clean_events(events: Optional[List[Dict]]) -> Optional[List[Dict]]:
        """
        Clean the events list, coercing event_id to str as required by the API.
        """
        if not events:
            return events
        return [
            {**event, "event_id": str(event["event_id"])} if "event_id" in event and event["event_id"] is not None else event
            for event in events
        ]

    @staticmethod
    def _clean_entities(entities: Optional[Union[List[Dict], Dict, str]]) -> Union[List[Dict], Dict]:
        """
        Clean the entities list.
        """
        if entities is None:
            return []

        if isinstance(entities, str):
            return {"carc_name": "*", "representation": entities}
        
        elif isinstance(entities, dict) and "carc_name" in entities and "representation" in entities:
            return entities
        
        elif isinstance(entities, dict) and "representation" in entities and len(entities) == 1:
            return {"carc_name": "*", "representation": list(entities.values())[0]}
        
        elif isinstance(entities, dict):
            entities = [entities]

        for entity in entities:
            if "id" in entity:
                entity["carc_id"] = entity["id"]
            elif "entity_id" in entity:
                entity["carc_id"] = entity["entity_id"]
                
        # clean up extra keys
        for entity in entities:
            if "id" in entity:
                del entity["id"]
            elif "entity_id" in entity:
                del entity["entity_id"]
        
        return entities
    
    @staticmethod
    def _clean_insight(insight: Union[int, str, dict]) -> dict:
        """
        Clean the insight.
        """
        if isinstance(insight, int):
            return {"insight_id": insight}
        elif isinstance(insight, str):
            return {"insight_id": int(insight)}
        elif isinstance(insight, dict):
            if "id" in insight:
                insight["insight_id"] = insight["id"]
                del insight["id"]
            elif "carc_id" in insight:
                insight["insight_id"] = insight["carc_id"]
                del insight["carc_id"]
            return insight

    def collect_framework_filters(
        self,
        framework: dict,
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> dict:
        """
        Retrieve available filters for a framework.

        Args:
            framework: Framework dictionary.
            on_progress: Optional callback invoked with the live job
                envelope while this request is queued behind other
                StarRocks-backed work (the precompute cache answers most
                calls synchronously -- this only applies to the live-fetch
                fallback on a cache miss). Never called for a request that
                never queues.

        Returns:
            Dictionary of available filters.
        """
        framework = self._validate_framework(framework)
        url = f"{self.base_framework_url}/filters"
        body = {"framework": framework}
        return poll_job_to_completion(
            initial=self._post(url, json=body, params={"poll": "true"}),
            poll_status=self.get_query_job,
            finalize=lambda job_id: self._post(
                url, json=body, params={"poll": "true", "job_id": job_id}
            ),
            on_progress=on_progress,
        )
    
    def check_framework_quote(
        self,
        framework: dict,
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> dict:
        """
        Get the quote for a framework: its price and the rows it would return.

        Args:
            framework: Framework dictionary.
            on_progress: Optional callback invoked with the live job
                envelope (``job_id``/``state``/``position``/``eta_seconds``/
                ``queue_wait_ms``/``is_heavy_query``) while this request is
                queued behind other StarRocks-backed work. Never called for
                a request that never queues.

        Returns:
            The quote: ``price``, ``used_rows_count``, ``valid`` and
            ``message``. ``used_rows_count`` is a pre-purchase estimate of
            the rows the framework returns today, so the final output may
            differ. It is ``None`` when the count was skipped because it
            cannot change the price, which is not the same as zero rows.
        """
        framework = self._validate_framework(framework)
        url = f"{self.base_framework_url}/order"
        body = {"framework": framework}
        return poll_job_to_completion(
            initial=self._post(url, json=body, params={"poll": "true"}),
            poll_status=self.get_query_job,
            finalize=lambda job_id: self._post(
                url, json=body, params={"poll": "true", "job_id": job_id}
            ),
            on_progress=on_progress,
        )

    def check_framework_price(
        self,
        framework: dict,
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> Optional[float]:
        """
        Check the price of a framework.

        Args:
            framework: Framework dictionary.
            on_progress: See :meth:`check_framework_quote`.

        Returns:
            The framework's price.
        """
        return self.check_framework_quote(framework, on_progress).get("price", None)

    def check_frameworks_quote(
        self,
        frameworks: List[dict],
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> dict:
        """
        Get the quote for several frameworks in one request.

        Args:
            frameworks: List of framework dictionaries.
            on_progress: See :meth:`check_framework_quote`.

        Returns:
            ``total_price``, ``number_of_frameworks`` and ``frameworks``: one
            entry per framework, in the order given, each with its ``price``
            and ``used_rows_count`` (see :meth:`check_framework_quote`). The
            API rejects the whole batch if any framework is invalid.
        """
        validated_frameworks = [
            self._validate_framework(framework) for framework in frameworks
        ]
        url = f"{self.base_framework_url}/metadata"
        body = {"frameworks": validated_frameworks}
        return poll_job_to_completion(
            initial=self._post(url, json=body, params={"poll": "true"}),
            poll_status=self.get_query_job,
            finalize=lambda job_id: self._post(
                url, json=body, params={"poll": "true", "job_id": job_id}
            ),
            on_progress=on_progress,
        )

    def collect_framework_filter_options(self, framework: dict, filter_key: str) -> dict:
        """
        Retrieve options for a specific filter in a framework.

        Args:
            framework: Framework dictionary.
            filter_key: Filter key to retrieve options for.

        Returns:
            Dictionary of filter options.
        """
        framework = self._validate_framework(framework)
        url = f"{self.base_framework_url}/filters/{filter_key}/options"
        return self._post(url, json={"framework": framework})

    def buy_frameworks(
        self,
        order: Union[List[dict], dict],
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> dict:
        """
        Purchase one or more frameworks.

        Args:
            order: List of framework dictionaries to purchase.
            on_progress: Optional callback invoked with the live job
                envelope while this request is queued behind other
                StarRocks-backed work. Never called for a request that
                never queues.

        Returns:
            Dictionary with purchase information.
        """
        if isinstance(order, dict):
            order = [order]

        validated_order = [self._validate_framework(framework) for framework in order]
        url = f"{self.base_framework_url}/buy"
        body = {"order": {"frameworks": validated_order}}
        return poll_job_to_completion(
            initial=self._post(url, json=body, params={"poll": "true"}),
            poll_status=self.get_query_job,
            finalize=lambda job_id: self._post(
                url, json=body, params={"poll": "true", "job_id": job_id}
            ),
            on_progress=on_progress,
        )

    def get_framework_data(
        self,
        framework_id: str,
        data_type: Optional[
            Literal["dataframe", "timeseries", "arrow", "polars"]
        ] = None,
        page: Optional[int] = None,
        size: Optional[int] = None,
        fetch_all: bool = True,
        on_progress: Optional[Callable[[dict], None]] = None,
    ) -> Union[pd.DataFrame, dict, "pa.Table", "pl.DataFrame"]:
        """
        Retrieve data for a specific framework.

        Args:
            framework_id: Framework ID.
            page: Page number (default 1).
            size: Number of items per page (default 100).
            data_type: Data type to retrieve ("dataframe" or "timeseries"
                over HTTP; "arrow" or "polars" over Arrow Flight at
                ``flight_location``, which needs ``pip install
                'carbonarc[arrow]'`` or ``'carbonarc[polars]'``).
            on_progress: Optional callback invoked with the live job
                envelope while this request is queued behind other
                StarRocks-backed work. Never called for a request that
                never queues, or for an Arrow Flight pull.

        Returns:
            Data as a DataFrame, dictionary, timeseries, pyarrow Table or
            polars DataFrame, depending on data_type.
        """
        if data_type in ("arrow", "polars"):
            if page or size or not fetch_all:
                logger.warning(
                    "Arrow Flight returns the whole framework; page and size are ignored"
                )
            table = self._read_framework_over_flight(framework_id)
            if data_type == "arrow":
                return table
            try:
                import polars as pl
            except ImportError as e:
                raise ImportError(
                    "data_type='polars' needs polars: pip install 'carbonarc[polars]'"
                ) from e
            return pl.from_arrow(table)

        endpoint = f"{framework_id}/data"
        if fetch_all:
            if page or size:
                logger.warning("Page and size are ignored when fetch_all is True")
            base_url = f"{self.base_framework_url}/{endpoint}?fetch_all=true"
        else:
            base_url = f"{self.base_framework_url}/{endpoint}?page={page}&size={size}"
        if data_type:
            base_url += f"&data_type={data_type}"

        def _fetch(job_id: Optional[str] = None) -> dict:
            url = f"{base_url}&poll=true"
            if job_id is not None:
                url += f"&job_id={job_id}"
            return self._get(url)

        response = poll_job_to_completion(
            initial=_fetch(),
            poll_status=self.get_query_job,
            finalize=_fetch,
            on_progress=on_progress,
        )

        if data_type == "dataframe":
            df = pd.DataFrame(response.get("data", {}))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"]).dt.date
            return df
        elif data_type == "timeseries":
            return timeseries_response_to_pandas(response=response)
        else:
            return response

    def _read_framework_over_flight(self, framework_id: str) -> "pa.Table":
        if not self.flight_location:
            raise InvalidConfigurationError(
                "Arrow pulls need the Flight server's address: "
                "CarbonArcClient(token, flight_location='grpc+tls://<host>:443')"
            )
        try:
            import pyarrow as pa
            from pyarrow import flight
        except ImportError as e:
            raise ImportError(
                "Arrow Flight pulls need pyarrow: pip install 'carbonarc[arrow]'"
                " (or 'carbonarc[polars]')"
            ) from e

        # The plane authenticates every call with the same API token as HTTP,
        # and addresses a framework with a CMD descriptor (power-api
        # app/flight/auth.py and descriptors.py).
        options = flight.FlightCallOptions(
            headers=[
                (b"authorization", f"Bearer {self.auth_token.auth_token}".encode())
            ],
            timeout=self.flight_timeout_seconds,
        )
        descriptor = flight.FlightDescriptor.for_command(
            json.dumps({"framework_id": framework_id}).encode()
        )
        try:
            with flight.connect(
                self.flight_location,
                generic_options=[
                    ("grpc.http2.lookahead_bytes", _FLIGHT_STREAM_WINDOW_BYTES)
                ],
            ) as client:

                def redeem(info: "flight.FlightInfo") -> "pa.Table":
                    return pa.concat_tables(
                        client.do_get(endpoint.ticket, options).read_all()
                        for endpoint in info.endpoints
                    )

                def pull() -> "pa.Table":
                    info = client.get_flight_info(descriptor, options)
                    try:
                        return redeem(info)
                    except flight.FlightUnauthenticatedError:
                        # A ticket lasts five minutes, and the server rejects
                        # an expired one exactly like a bad token. GetFlightInfo
                        # just accepted this token, so ask for a fresh ticket once.
                        return redeem(client.get_flight_info(descriptor, options))

                for attempt in range(1, _FLIGHT_UNAVAILABLE_ATTEMPTS):
                    try:
                        return pull()
                    except flight.FlightUnavailableError as e:
                        if not _sent_by_flight_server(e):
                            raise
                        pause = _FLIGHT_RETRY_BASE_SECONDS * 2 ** (attempt - 1)
                        logger.warning(
                            "Flight server busy, retrying in %.0fs (%d/%d)",
                            pause,
                            attempt,
                            _FLIGHT_UNAVAILABLE_ATTEMPTS - 1,
                        )
                        time.sleep(pause)
                return pull()
        # The SDK's own exceptions, as the HTTP path raises for 401 and 403, so
        # callers catch one family whichever data_type they ask for.
        except flight.FlightUnauthenticatedError as e:
            raise AuthenticationError(str(e), status_code=401) from e
        except flight.FlightUnauthorizedError as e:
            raise ForbiddenError(str(e), status_code=403) from e
        except flight.FlightServerError as e:
            # e.g. the framework's data changed upstream since it was bought.
            raise CarbonArcException(str(e)) from e

    def get_framework_panel_debias_data(
        self,
        framework_id: str,
        insight_id: Optional[int] = None,
        data_type: Optional[Literal["dataframe", "timeseries"]] = None,
        page: Optional[int] = None,
        size: Optional[int] = None,
        fetch_all: bool = True,
    ) -> Union[pd.DataFrame, dict]:
        """
        Retrieve Panel Debias data for a specific framework. This will run a panel debias on the framework data using the framework as the value and the insight given at the location level as the reference.
        Args:
            framework_id: Framework ID.
            insight_id: Insight ID to use as the reference for panel debiasing.
            data_type: Data type to retrieve ("dataframe" or "timeseries").
            page: Page number (default None).
            size: Number of items per page (default None).
            fetch_all: Whether to fetch all data (default True).
        """
        endpoint = f"{framework_id}/panel-debias"
        url = f"{self.base_framework_url}/{endpoint}"
        params = {}
        if fetch_all:
            params["fetch_all"] = "true"
        else:
            if page is not None:
                params["page"] = page
            if size is not None:
                params["size"] = size
        if insight_id is not None:
            params["insight_id"] = insight_id
        if data_type is not None:
            params["data_type"] = data_type

        response = self._get(url, params=params)

        if data_type == "dataframe":
            df = pd.DataFrame(response.get("data", {}))
            if "date" in df.columns:
                df["date"] = pd.to_datetime(df["date"]).dt.date
            return df
        elif data_type == "timeseries":
            return timeseries_response_to_pandas(response=response)
        else:
            return response
    
    def get_valid_insights_for_framework_panel_debias(self, framework_id: str) -> List[int]:
        """
        Retrieve valid insights for a framework.
        """
        endpoint = f"{framework_id}/panel-debias-info"
        url = f"{self.base_framework_url}/{endpoint}"
        return self._get(url)
            
    def stream_framework_data(
        self,
        framework_id: str,
        data_type: Optional[Literal["dataframe", "timeseries"]] = None,
        on_progress: Optional[Callable[[dict], None]] = None,
    ):
        """
        Iterate over all data for a framework, yielding each page.

        Args:
            framework_id: Framework ID.
            page_size: Number of items per page (default 100).
            data_type: Data type to yield ("dataframe" or "timeseries").
            on_progress: Optional callback invoked with the live job
                envelope while a page's own request is queued behind other
                StarRocks-backed work.

        Yields:
            Data for each page as a DataFrame, timeseries, or dictionary.
        """
        page = 1
        while True:
            response = self.get_framework_data(
                framework_id=framework_id,
                fetch_all=True,
                on_progress=on_progress,
            )
            if not response:
                break
            total_pages = response.get("pages", 0)
            if page > total_pages:
                break
            if data_type == "dataframe":
                yield pd.DataFrame(response.get("data", {}))
            elif data_type == "timeseries":
                yield timeseries_response_to_pandas(response=response)
            else:
                yield response
            page += 1
    
    def get_framework_metadata(self, framework_id: str) -> dict:
        """
        Retrieve metadata for a specific framework.

        Args:
            framework_id: Framework ID.

        Returns:
            Dictionary of framework metadata.
        """
        endpoint = f"{framework_id}/metadata"
        url = f"{self.base_framework_url}/{endpoint}"
        return self._get(url)
    
    def get_framework_status(self, framework_id: Union[str, list[str]]) -> dict:
        """
        Retrieve status for a specific framework.
        """
        endpoint = "framework-status"
        url = f"{self.base_framework_url}/{endpoint}"
        params = {"framework_id": framework_id}
        return self._get(url, params=params)
    
