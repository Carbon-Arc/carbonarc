from typing import Optional

from carbonarc.block import BlockAPIClient
from carbonarc.catalog import CatalogAPIClient
from carbonarc.data import DataAPIClient
from carbonarc.docs import DocsAPIClient
from carbonarc.explorer import FLIGHT_TIMEOUT_SECONDS, ExplorerAPIClient
from carbonarc.client import PlatformAPIClient
from carbonarc.ontology import OntologyAPIClient
from carbonarc.prisms import PrismAPIClient
from carbonarc.transcripts import TranscriptAPIClient


class CarbonArcClient:
    """
    A client for interacting with the Carbon Arc API.
    """

    def __init__(
        self,
        token: str,
        host: str = "https://api.carbonarc.co",
        cams_host: str = "https://app.carbonarc.co",
        version: str = "v2",
        flight_location: Optional[str] = None,
        flight_timeout_seconds: Optional[float] = FLIGHT_TIMEOUT_SECONDS,
    ):
        """
        Initialize CarbonArcClient with an authentication token and user agent.

        Args:
            token (str): The authentication token to be used for requests.
            host (str): Base URL of the data API (power-api). Hosts
                ``/v2/*`` routes — data library, catalog, ontology,
                explorer, platform/billing, docs download.
            cams_host (str): Base URL of the admin/auth API (CAMS). Hosts
                ``/api/v1/*`` routes — all of Block (dataset discovery,
                request lifecycle, pre-approvals, S3 ARN management,
                Polaris credential rotation). Used only by
                :class:`BlockAPIClient`. The two backends live on separate
                hostnames in every environment (prod, stage, dev, local).
            version (str): The data-API version to use.
            flight_location (str): Address of the Arrow Flight server, e.g.
                ``grpc+tls://<host>:443``. Needed only for
                ``explorer.get_framework_data(data_type="arrow" | "polars")``.
            flight_timeout_seconds (float): Deadline for each Flight call,
                including the whole data stream (default 900). None waits
                indefinitely.
        """
        self.block = BlockAPIClient(
            token=token, host=host, cams_host=cams_host, version=version
        )
        self.catalog = CatalogAPIClient(token=token, host=host, version=version)
        self.data = DataAPIClient(token=token, host=host, version=version)
        self.docs = DocsAPIClient(token=token, host=host, version=version)
        self.explorer = ExplorerAPIClient(
            token=token,
            host=host,
            version=version,
            flight_location=flight_location,
            flight_timeout_seconds=flight_timeout_seconds,
        )
        self.client = PlatformAPIClient(token=token, host=host, version=version)
        self.ontology = OntologyAPIClient(token=token, host=host, version=version)
        self.prisms = PrismAPIClient(token=token, host=host, version=version)
        self.transcripts = TranscriptAPIClient(token=token, host=host, version=version)
