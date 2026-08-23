"""
Contract tests for the GraphQL response parsers.

Each test runs against a real captured response. If Home Depot changes a
selection set or renames a field, these fail loudly instead of the scanner
quietly writing "N/A" into every record.
"""

import json

import pytest

import itemsearchworking as isw

STORE, ZIP, ITEM = "1254", "13413", "306307816"


class TestProductParser:
    def test_returns_a_record(self, product_response):
        assert isw.parse_product_to_record(product_response, STORE, ZIP, ITEM) is not None

    def test_required_keys_present(self, product_response):
        rec = isw.parse_product_to_record(product_response, STORE, ZIP, ITEM)
        required = {
            "itemId", "brandName", "productLabel", "itemUrl", "imageUrl", "upc",
            "storeId", "storeZipCode", "value", "dollarOff", "percentageOff",
            "clearanceValue", "inStoreStock", "AisleBay",
        }
        assert required <= set(rec), f"missing: {required - set(rec)}"

    def test_identifiers_resolve(self, product_response):
        rec = isw.parse_product_to_record(product_response, STORE, ZIP, ITEM)
        assert rec["brandName"] != "N/A"
        assert rec["productLabel"] != "N/A"

    def test_pricing_is_populated(self, product_response):
        rec = isw.parse_product_to_record(product_response, STORE, ZIP, ITEM)
        assert rec["value"] != "N/A"
        float(rec["value"])  # must be numeric-parseable

    def test_store_context_echoed_back(self, product_response):
        rec = isw.parse_product_to_record(product_response, STORE, ZIP, ITEM)
        assert rec["storeId"] == STORE and rec["storeZipCode"] == ZIP

    def test_item_url_is_absolute(self, product_response):
        rec = isw.parse_product_to_record(product_response, STORE, ZIP, ITEM)
        assert rec["itemUrl"].startswith("https://www.homedepot.com")

    def test_image_size_placeholder_substituted(self, product_response):
        rec = isw.parse_product_to_record(product_response, STORE, ZIP, ITEM)
        if rec["imageUrl"]:
            assert "<SIZE>" not in rec["imageUrl"] and "&lt;SIZE&gt;" not in rec["imageUrl"]

    @pytest.mark.parametrize("body", ["", "null", "{}", '{"data":null}', '{"data":{"product":null}}', "garbage"])
    def test_malformed_input_returns_none_not_raise(self, body):
        assert isw.parse_product_to_record(body, STORE, ZIP, ITEM) is None

    def test_store_sku_extraction(self, product_response):
        sku = isw.extract_store_sku(product_response)
        assert sku and sku != "N/A"


class TestMediaPriceInventoryParser:
    def test_stock_is_int_or_none(self, mpi_response):
        stock = isw.parse_media_price_inventory_stock(mpi_response, ITEM)
        assert stock is None or isinstance(stock, int)

    def test_pricing_returns_mapping(self, mpi_response):
        pricing = isw.parse_media_price_inventory_pricing(mpi_response, ITEM)
        assert isinstance(pricing, dict)

    def test_single_entry_response_tolerates_id_mismatch(self, mpi_response):
        """
        For a one-item request HD sometimes echoes an OMS alias rather than the
        id we asked for, so trusting the sole entry is intended.
        """
        assert isw.parse_media_price_inventory_stock(mpi_response, "000000000") is not None

    def test_batched_response_never_misattributes_stock(self):
        """
        mediaPriceInventory is called with up to MPI_CHUNK ids at once. Falling
        back to the first entry there would report one item's inventory under
        another item's id -- silently wrong, and invisible downstream.
        """
        batched = json.dumps({"data": {"mediaPriceInventory": {"productDetailsList": [
            {"itemId": "111111111", "storeInventory": {"totalQuantity": 7}},
            {"itemId": "222222222", "storeInventory": {"totalQuantity": 9}},
        ]}}})
        assert isw.parse_media_price_inventory_stock(batched, "111111111") == 7
        assert isw.parse_media_price_inventory_stock(batched, "222222222") == 9
        assert isw.parse_media_price_inventory_stock(batched, "999999999") is None

    @pytest.mark.parametrize("body", ["", "{}", "garbage", '{"data":{}}'])
    def test_malformed_input_does_not_raise(self, body):
        isw.parse_media_price_inventory_stock(body, ITEM)
        isw.parse_media_price_inventory_pricing(body, ITEM)


class TestSearchModel:
    def test_report_and_products_present(self, search_response):
        sm = json.loads(search_response)["data"]["searchModel"]
        assert "searchReport" in sm and "products" in sm

    def test_total_products_is_int(self, search_response):
        report = json.loads(search_response)["data"]["searchModel"]["searchReport"]
        assert isinstance(report["totalProducts"], int)

    def test_products_carry_pricing_and_identifiers(self, search_response):
        products = json.loads(search_response)["data"]["searchModel"]["products"]
        if not products:
            pytest.skip("fixture captured an empty category page")
        for p in products[:5]:
            assert "itemId" in p
            assert "identifiers" in p
            assert "pricing" in p


class TestGraphQLOkHelper:
    def test_accepts_real_product_response(self, product_response):
        assert isw.is_graphql_ok(product_response) is True

    @pytest.mark.parametrize("body", [
        '{"data":{"GenericError":null},"error":[{"message":"Generic errors"}]}',  # the 206 body
        '{"errors":[{"message":"ItemId: 1 not found"}]}',
        "<HTML><HEAD><TITLE>Access Denied</TITLE></HEAD></HTML>",
        "",
        "{}",
    ])
    def test_rejects_failure_bodies(self, body):
        assert isw.is_graphql_ok(body) is False


class TestQueryPayloads:
    def test_build_variables_shape(self):
        v = isw.build_variables(ITEM, STORE, ZIP, "svoc")
        assert v["itemId"] == ITEM and v["storeId"] == STORE and v["zipCode"] == ZIP
        assert v["loyaltyMembershipInput"]["svocID"] == "svoc"

    def test_build_variables_stringifies(self):
        v = isw.build_variables(123, 456, 789, "")
        assert all(isinstance(v[k], str) for k in ("itemId", "storeId", "zipCode"))

    def test_headers_include_cookie_only_when_given(self):
        assert "cookie" not in isw.build_headers("b2b-pip-desktop", "UA")
        assert isw.build_headers("b2b-pip-desktop", "UA", cookie_str="a=b")["cookie"] == "a=b"

    @pytest.mark.parametrize("query_attr", ["GRAPHQL_QUERY", "AISLEBAY_QUERY", "MEDIA_PRICE_INVENTORY_QUERY"])
    def test_queries_are_non_empty_strings(self, query_attr):
        q = getattr(isw, query_attr)
        assert isinstance(q, str) and q.strip()
