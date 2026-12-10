"""Coupa tap class."""

from typing import List

from hotglue_singer_sdk import Stream, Tap
from hotglue_singer_sdk import typing as th  # JSON schema typing helpers
from hotglue_singer_sdk.helpers.capabilities import AlertingLevel

from tap_coupa.streams import InvoicesStream
from tap_coupa.streams import InvoiceScansStream
from tap_coupa.streams import InvoiceAttachmentsStream
from tap_coupa.streams import SuppliersStream

STREAM_TYPES = [
    InvoicesStream,
    InvoiceScansStream,
    InvoiceAttachmentsStream,
    SuppliersStream,
]


class TapCoupa(Tap):
    """Coupa tap class."""
    name = "tap-coupa"
    alerting_level = AlertingLevel.WARNING

    config_jsonschema = th.PropertiesList(
        th.Property("instance_name", th.StringType, required=True),
        th.Property("client_id", th.StringType, required=True),
        th.Property("client_secret", th.StringType, required=True),
        th.Property(
            "scope",
            th.StringType,
            description=(
                "Optional OAuth2 scopes (space-separated). When omitted, the tap requests "
                "core.common.read plus scopes for selected catalog streams only."
            ),
        ),
        th.Property("start_date", th.DateTimeType, default="2000-01-01T00:00:00.000Z"),
        th.Property("limit", th.IntegerType, default=50),
        th.Property(
            "fetch_parallelism",
            th.IntegerType,
            default=15,
            description="Parallel API page workers for incremental streams (invoices, suppliers).",
        ),
        th.Property(
            "invoice_batch_size",
            th.IntegerType,
            default=1000,
            description=(
                "Invoices only: target records per parallel API page batch and per "
                "invoice_scans / invoice_attachments zip pass (default 1000). "
                "Batches are rounded down to whole pages of size limit."
            ),
        ),
        th.Property(
            "invoice_download_parallelism",
            th.IntegerType,
            default=15,
            description="Invoices only: parallel workers when downloading scan PDFs and attachments per batch.",
        ),
        th.Property(
            "invoice_fetch_parallelism",
            th.IntegerType,
            description="Deprecated alias for fetch_parallelism (invoices only backward compat).",
        ),
        th.Property(
            "resume_from_offset",
            th.IntegerType,
            description="Optional. Start invoice fetch from this API offset (e.g. 5000) instead of from the beginning.",
        ),
    ).to_dict()

    def discover_streams(self) -> List[Stream]:
        """Return a list of discovered streams."""
        return [stream_class(tap=self) for stream_class in STREAM_TYPES]


if __name__ == "__main__":
    TapCoupa.cli()
