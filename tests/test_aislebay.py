"""
Regression tests for the aislebay silent-empty failure.

Background: the endpoint intermittently answers HTTP 200 with ``data`` present,
no ``errors``, and ``storeSkus: []`` -- but *without* the ``searchReport`` block
that a genuine "no aisle for this SKU" answer carries. Measured against a SKU
known to have aisle data, roughly half of identical requests came back that way.

Because HTTP status was 200 and ``errors`` was absent, every check in the
codebase read that as success, the parser emitted ``Aisle: "N/A"``, and callers
persisted it as though the item truly had no location. Roughly a quarter of
records in the reference deployment were in that state.

These tests pin the distinction so it cannot regress.
"""

import itemsearchworking as isw

# The exact shapes observed against the live gateway.
DEGRADED = '{"data":{"aislebay":{"storeSkus":[]}}}'
EMPTY = (
    '{"data":{"aislebay":{"searchReport":{"storeId":"1254","recordCount":0},'
    '"storeSkus":[]}}}'
)
GQL_ERRORS = '{"errors":[{"message":"Generic errors"}]}'
NOT_JSON = "<HTML><HEAD><TITLE>Access Denied</TITLE></HEAD></HTML>"
NULL_DATA = '{"data":{"aislebay":null}}'


class TestClassification:
    def test_populated_response_is_data(self, aislebay_response):
        assert isw.classify_aislebay_response(aislebay_response) == "data"

    def test_missing_search_report_is_degraded_not_empty(self):
        """The core bug: absent searchReport must never read as an answer."""
        assert isw.classify_aislebay_response(DEGRADED) == "degraded"

    def test_record_count_zero_is_authoritative_empty(self):
        """recordCount == 0 genuinely means this SKU has no aisle here."""
        assert isw.classify_aislebay_response(EMPTY) == "empty"

    def test_graphql_errors_are_invalid(self):
        assert isw.classify_aislebay_response(GQL_ERRORS) == "invalid"

    def test_non_json_is_invalid(self):
        assert isw.classify_aislebay_response(NOT_JSON) == "invalid"

    def test_null_aislebay_node_is_invalid(self):
        assert isw.classify_aislebay_response(NULL_DATA) == "invalid"

    def test_degraded_and_empty_are_distinguishable(self):
        """Both have empty storeSkus; only searchReport separates them."""
        assert isw.classify_aislebay_response(DEGRADED) != isw.classify_aislebay_response(EMPTY)


class TestRecordApplication:
    def test_data_populates_fields_and_marks_ok(self, aislebay_response):
        rec = isw.apply_aislebay_to_record({}, aislebay_response, "data")
        assert rec["AisleBay"]["Status"] == "ok"
        assert rec["AisleBay"]["Aisle"] != "N/A"
        assert rec["AisleBay"]["Bay"] != "N/A"

    def test_empty_marks_none(self):
        rec = isw.apply_aislebay_to_record({}, EMPTY, "empty")
        assert rec["AisleBay"]["Status"] == "none"

    def test_degraded_marks_unavailable_not_none(self):
        """A failed lookup must be distinguishable from a real absence."""
        rec = isw.apply_aislebay_to_record({}, DEGRADED, "degraded")
        assert rec["AisleBay"]["Status"] == "unavailable"

    def test_status_always_present(self, aislebay_response):
        for body, outcome in ((aislebay_response, "data"), (EMPTY, "empty"), (DEGRADED, "degraded")):
            rec = isw.apply_aislebay_to_record({}, body, outcome)
            assert "Status" in rec["AisleBay"]

    def test_preserves_existing_record_keys(self, aislebay_response):
        rec = isw.apply_aislebay_to_record({"itemId": "123", "value": "9.99"}, aislebay_response, "data")
        assert rec["itemId"] == "123" and rec["value"] == "9.99"

    def test_repairs_malformed_aislebay_field(self, aislebay_response):
        """Some records carry a non-dict AisleBay; don't crash on them."""
        rec = isw.apply_aislebay_to_record({"AisleBay": "N/A"}, aislebay_response, "data")
        assert isinstance(rec["AisleBay"], dict)
        assert rec["AisleBay"]["Status"] == "ok"


class TestParser:
    def test_extracts_known_values(self, aislebay_response):
        fields = isw.parse_aislebay_to_fields(aislebay_response)
        assert fields["Aisle"] and fields["Aisle"] != "N/A"
        assert set(fields) >= {"Aisle", "Bay", "Location Description"}

    def test_degraded_yields_placeholders_without_raising(self):
        assert isw.parse_aislebay_to_fields(DEGRADED)["Aisle"] == "N/A"

    def test_garbage_input_does_not_raise(self):
        assert isw.parse_aislebay_to_fields(NOT_JSON)["Aisle"] == "N/A"


def test_retry_budget_is_configurable_and_sane():
    assert isw.AISLEBAY_MAX_ATTEMPTS >= 1
    assert isw.AISLEBAY_RETRY_BASE_SECONDS >= 0
