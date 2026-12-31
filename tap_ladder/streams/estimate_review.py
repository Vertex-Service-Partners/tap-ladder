"""Estimate review streams: the 12 lists under ``/api/v1/estimate-review/``.

These replace the nightly Postgres export of Ladder's ``external_metrics``
schema (``ARCH_RAW.MAIVE_POSTGRES_RAW``). Each list has the same name as its
table or view there.

Every list is a full reload. Ladder changes, replaces and removes rows after
they are first served and offers no "changed since" filter, so there is no
replication key: pair these streams with a loader that **overwrites** the
table, or removed rows will linger. They are not selected by default, but
Meltano's own default select (``*.*``) turns every stream on, so each pipeline
must name the streams it wants.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any

from singer_sdk import typing as th
from singer_sdk.pagination import JSONPathPaginator

from tap_ladder.client import LadderStream

if sys.version_info >= (3, 12):
    from typing import override
else:  # pragma: no cover
    from typing_extensions import override

if TYPE_CHECKING:
    from singer_sdk.helpers.types import Context

PAGE_SIZE = 1000  # API max for these lists (default 500)

_ID = th.IntegerType
_INT = th.IntegerType(nullable=True)
_NUM = th.NumberType(nullable=True)
_STR = th.StringType(nullable=True)
_BOOL = th.BooleanType(nullable=True)
_TS = th.DateTimeType(nullable=True)
_STR_LIST = th.ArrayType(th.StringType, nullable=True)
_INT_LIST = th.ArrayType(th.IntegerType, nullable=True)
# Nested JSON whose shape is not part of Ladder's contract. With no
# ``properties`` the SDK passes it through untouched and it lands as a VARIANT.
_JSON = th.CustomType({"type": ["object", "array", "null"]})


class EstimateReviewStream(LadderStream):
    """Base for ``GET /api/v1/estimate-review/<name>``: full reload, oldest id first."""

    primary_keys = ("id",)
    replication_key = None
    records_jsonpath = "$.items[*]"
    selected_by_default = False

    @property
    @override
    def path(self) -> str:
        """Each list is served under its own name."""
        return f"/api/v1/estimate-review/{self.name}"

    @override
    def get_new_paginator(self) -> JSONPathPaginator:
        """Follow ``next_page`` as ``cursor`` until it is null."""
        return JSONPathPaginator("$.next_page")

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: Any | None,
    ) -> dict[str, Any]:
        """Ask for the largest page; requests URL-encodes the cursor."""
        del context
        params: dict[str, Any] = {"size": PAGE_SIZE}
        if next_page_token:
            params["cursor"] = next_page_token
        return params


class EstimateReviewResultsStream(EstimateReviewStream):
    """One estimate review."""

    name = "estimate_review_results"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("project_id", _INT),
        th.Property("tenant_name", _STR),
        th.Property("business_unit_id", _INT),
        th.Property("job_ids", _STR_LIST),
        th.Property("form_job_ids", _STR_LIST),
        th.Property("estimate_ids", _STR_LIST),
        th.Property("rilla_links", _STR_LIST),
        th.Property("conversation_source", _STR),
        th.Property("deviation_count", _INT),
        th.Property("total_value_undersold", _NUM),
        th.Property("total_value_oversold", _NUM),
        th.Property("estimate_sold_time", _TS),
        th.Property("original_project_cost", _NUM),
        th.Property("original_project_price", _NUM),
        th.Property("original_project_margin", _NUM),
        th.Property("absolute_margin_compression", _NUM),
        th.Property("deviations", _JSON),
        th.Property("prediction_id", _STR),
        th.Property("created_at", _TS),
    ).to_dict()


_DEVIATION_PROPERTIES = (
    th.Property("id", _ID),
    th.Property("estimate_review_id", _INT),
    th.Property("deviation_class", _STR),
    th.Property("explanation", _STR),
    th.Property("created_at", _TS),
    th.Property("validated", _BOOL),
    th.Property("updated_at", _TS),
    th.Property("tenant_name", _STR),
)


class DeviationsStream(EstimateReviewStream):
    """One difference between the conversation and the estimate."""

    name = "deviations"
    schema = th.PropertiesList(*_DEVIATION_PROPERTIES).to_dict()


class DeviationsWithValidatedValueStream(EstimateReviewStream):
    """A deviation with its confirmed revenue change."""

    name = "deviations_with_validated_value"
    schema = th.PropertiesList(
        *_DEVIATION_PROPERTIES,
        th.Property("validated_value", _NUM),
        th.Property("baseline_at", _TS),
        th.Property("observed_at", _TS),
    ).to_dict()


class DeviationLineItemsStream(EstimateReviewStream):
    """The predicted line item for a deviation."""

    name = "deviation_line_items"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("deviation_id", _INT),
        th.Property("quantity", _NUM),
        th.Property("matched_pricebook_item_id", _INT),
        th.Property("matched_pricebook_item_display_name", _STR),
        th.Property("unit_cost", _NUM),
        th.Property("total_cost", _NUM),
        th.Property("unit_cost_delta", _NUM),
        th.Property("original_item_id", _INT),
        th.Property("original_display_name", _STR),
        th.Property("original_quantity", _NUM),
        th.Property("original_unit_cost", _NUM),
    ).to_dict()


class DeviationOccurrencesStream(EstimateReviewStream):
    """A moment in a recording where a deviation came up."""

    name = "deviation_occurrences"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("deviation_id", _INT),
        th.Property("conversation_idx", _INT),
        th.Property("timestamp", _STR, description="Position in the recording, as text"),
    ).to_dict()


class ArtifactDiffsStream(EstimateReviewStream):
    """One comparison of a later estimate, change order or purchase order."""

    name = "artifact_diffs"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("project_id", _INT),
        th.Property("estimate_id", _STR),
        th.Property("has_changes", _BOOL),
        th.Property("created_at", _TS),
        th.Property("updated_at", _TS),
        th.Property("tenant_name", _STR),
        th.Property("total_cost_change", _NUM),
        th.Property("total_value_change", _NUM),
        th.Property("baseline_at", _TS),
        th.Property("observed_at", _TS),
        th.Property("artifact_type", _STR),
        th.Property("artifact_id", _STR),
        # Null on every row so far; typed as in the Postgres export.
        th.Property("purchase_order_id", _INT),
        th.Property("purchase_order_number", _STR),
        th.Property("invoice_id", _INT),
        th.Property("job_id", _INT),
        th.Property("source_purchase_orders", _JSON),
        th.Property("tenant_id", _STR),
        th.Property("sold_by_id", _INT),
        th.Property("sold_by_name", _STR),
    ).to_dict()


class ArtifactDiffItemsStream(EstimateReviewStream):
    """One line item added or removed in a comparison."""

    name = "artifact_diff_items"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("artifact_diff_id", _INT),
        th.Property("item_id", _STR),
        th.Property("change_type", _STR),
        th.Property("updated_at", _TS),
        th.Property("created_at", _TS),
        th.Property("validated_deviation_id", _INT),
        th.Property("validation_metadata", _JSON),
        th.Property("cost_change", _NUM),
        th.Property("value_change", _NUM),
        th.Property("implied_service_sku_id", _INT),
        th.Property("implied_service_sku_name", _STR),
        th.Property("implied_service_group_id", _STR),
        th.Property("implied_service_net_qty_delta", _NUM),
        th.Property("implied_service_value_change", _NUM),
        th.Property("implied_service_checksum", _JSON),
        th.Property("source_item_ids", _INT_LIST),
        th.Property("description", _STR),
        th.Property("qty_delta", _NUM),
        th.Property("unit_rate", _NUM),
        th.Property("total_price_delta", _NUM),
        th.Property("total_cost_delta", _NUM),
        th.Property("sku_id", _INT),
        th.Property("sku_name", _STR),
        th.Property("sku_display_name", _STR),
        th.Property("sku_type", _STR),
        th.Property("change_group_id", _STR),
        th.Property("change_group_origin_id", _STR),
        th.Property("change_group_side", _STR),
        th.Property("change_group_allocated_qty", _NUM),
        th.Property("change_group_is_color_swap", _BOOL),
    ).to_dict()


class ValidatedDiffItemsWithDeviationsStream(EstimateReviewStream):
    """A line item that confirmed a deviation.

    ``id`` is the row's ``id`` in ``artifact_diff_items``. The Postgres view had
    no key, which is why the old export could only append it.
    """

    name = "validated_diff_items_with_deviations"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("project_id", _INT),
        th.Property("tenant_name", _STR),
        th.Property("tenant_id", _STR),
        th.Property("validation_source", _STR),
        th.Property("artifact_id", _STR),
        th.Property("baseline_at", _TS),
        th.Property("observed_at", _TS),
        th.Property("change_type", _STR),
        th.Property("description", _STR),
        th.Property("qty_delta", _NUM),
        th.Property("unit_rate", _NUM),
        th.Property("total_price_delta", _NUM),
        th.Property("total_cost_delta", _NUM),
        th.Property("sku_id", _INT),
        th.Property("sku_name", _STR),
        th.Property("sku_display_name", _STR),
        th.Property("sku_type", _STR),
        th.Property("value_change", _NUM),
        th.Property("deviation_class", _STR),
        th.Property("explanation", _STR),
        th.Property("matched_pricebook_item_display_name", _STR),
        th.Property("quantity", _NUM),
        th.Property("unit_cost", _NUM),
        th.Property("total_cost", _NUM),
        th.Property("validated_value", _NUM),
        th.Property("rationale", _STR),
    ).to_dict()


class CoverageProjectSnapshotsStream(EstimateReviewStream):
    """Which records a project has: sold estimate, recording, cooldown form."""

    name = "coverage_project_snapshots"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("tenant_name", _STR),
        th.Property("computed_at", _TS),
        th.Property("project_id", _INT),
        th.Property("project_created_at", _TS),
        th.Property("first_sold_estimate_at", _TS),
        th.Property("has_sold_estimate", _BOOL),
        th.Property("has_rilla", _BOOL),
        th.Property("has_cooldown_form", _BOOL),
        th.Property("job_ids", _STR_LIST),
        th.Property("unlinked_job_ids", _STR_LIST),
        th.Property("rilla_job_ids", _STR_LIST),
        th.Property("cooldown_form_job_ids", _STR_LIST),
        th.Property("sold_estimate_ids", _STR_LIST),
        th.Property("error", _STR),
        th.Property("first_sold_by_id", _INT),
        th.Property("first_sold_by_name", _STR),
    ).to_dict()


class P2PResultsStream(EstimateReviewStream):
    """One Pitch to Production summary."""

    name = "p2p_results"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("tenant_name", _STR),
        th.Property("project_id", _INT),
        th.Property("form_job_ids", _STR_LIST),
        th.Property("result_payload", _JSON),
        th.Property("created_at", _TS),
    ).to_dict()


class WowResultsStream(EstimateReviewStream):
    """One Wow gift recommendation, with its selection and approval.

    Holds the customer's billing name and address (PII). Ladder leaves out
    ``selection_token``, ``approval_token`` and ``reviewed_by_workos_user_id``.
    """

    name = "wow_results"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("tenant_name", _STR),
        th.Property("project_id", _INT),
        th.Property("form_job_ids", _STR_LIST),
        th.Property("result_payload", _JSON),
        th.Property("created_at", _TS),
        th.Property("selected_gift_note", _STR),
        th.Property("sold_by_id", _INT),
        th.Property("sold_by_name", _STR),
        th.Property("bill_to_name", _STR),
        th.Property("bill_to_street", _STR),
        th.Property("bill_to_street2", _STR),
        th.Property("bill_to_city", _STR),
        th.Property("bill_to_state", _STR),
        th.Property("bill_to_postal_code", _STR),
        th.Property("bill_to_country", _STR),
        th.Property("selected_wow_recommendation_item_id", _INT),
        th.Property("business_unit_id", _INT),
        th.Property("approval_status", _STR),
        th.Property("reviewed_at", _TS),
        th.Property("reviewed_by_name", _STR),
    ).to_dict()


class WowRecommendationItemsStream(EstimateReviewStream):
    """One gift option in a recommendation."""

    name = "wow_recommendation_items"
    schema = th.PropertiesList(
        th.Property("id", _ID),
        th.Property("wow_result_id", _INT),
        th.Property("product_title", _STR),
        th.Property("product_url", _STR),
        th.Property("price", _NUM),
        th.Property("thumbnail_url", _STR),
        th.Property("gift_note", _STR),
        th.Property("created_at", _TS),
    ).to_dict()


ESTIMATE_REVIEW_STREAMS: tuple[type[EstimateReviewStream], ...] = (
    EstimateReviewResultsStream,
    DeviationsStream,
    DeviationsWithValidatedValueStream,
    DeviationLineItemsStream,
    DeviationOccurrencesStream,
    ArtifactDiffsStream,
    ArtifactDiffItemsStream,
    ValidatedDiffItemsWithDeviationsStream,
    CoverageProjectSnapshotsStream,
    P2PResultsStream,
    WowResultsStream,
    WowRecommendationItemsStream,
)
