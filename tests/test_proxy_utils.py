"""
Tests for the bundled proxy helpers.

These previously lived in an unshipped module. When the import failed the names
bound to ``None``, the pool stayed empty, and proxy support was silently dead on
every fresh clone.
"""

import pytest

import proxy_utils


class TestParsing:
    def test_host_port(self):
        p = proxy_utils._parse_proxy_line("1.2.3.4:8080")
        assert p["host"] == "1.2.3.4" and p["port"] == "8080"
        assert p["user"] is None and p["pass"] is None

    def test_host_port_user_pass(self):
        p = proxy_utils._parse_proxy_line("1.2.3.4:8080:alice:s3cret")
        assert (p["host"], p["port"], p["user"], p["pass"]) == ("1.2.3.4", "8080", "alice", "s3cret")

    def test_password_containing_colons_is_preserved(self):
        """Provider passwords often contain ':'; naive split would truncate them."""
        p = proxy_utils._parse_proxy_line("h:1:user:pa:ss:word")
        assert p["pass"] == "pa:ss:word"

    def test_scheme_url_with_credentials(self):
        p = proxy_utils._parse_proxy_line("http://alice:s3cret@1.2.3.4:8080")
        assert (p["host"], p["port"], p["user"], p["pass"]) == ("1.2.3.4", "8080", "alice", "s3cret")
        assert p["scheme"] == "http"

    def test_socks_scheme_preserved(self):
        p = proxy_utils._parse_proxy_line("socks5://1.2.3.4:1080")
        assert p["scheme"] == "socks5"

    @pytest.mark.parametrize("line", ["nonsense", "host-only", "://bad", "a:b:c"])
    def test_unusable_lines_rejected(self, line):
        assert proxy_utils._parse_proxy_line(line) is None


class TestLoading:
    def test_missing_file_returns_empty_not_raises(self, tmp_path):
        """A deployment without proxies must degrade to direct, not fail to boot."""
        assert proxy_utils.load_proxies(str(tmp_path / "nope.txt")) == []

    def test_comments_and_blanks_skipped(self, tmp_path):
        f = tmp_path / "p.txt"
        f.write_text("# comment\n\n1.2.3.4:8080\n\n# another\n5.6.7.8:9090\n")
        assert len(proxy_utils.load_proxies(str(f))) == 2

    def test_one_bad_line_does_not_discard_the_pool(self, tmp_path):
        f = tmp_path / "p.txt"
        f.write_text("1.2.3.4:8080\nTOTAL GARBAGE\n5.6.7.8:9090\n")
        assert len(proxy_utils.load_proxies(str(f))) == 2

    def test_empty_file(self, tmp_path):
        f = tmp_path / "p.txt"
        f.write_text("")
        assert proxy_utils.load_proxies(str(f)) == []


class TestFormatting:
    def test_url_with_auth(self):
        p = proxy_utils._parse_proxy_line("1.2.3.4:8080:alice:s3cret")
        assert proxy_utils.format_proxy_url(p) == "http://alice:s3cret@1.2.3.4:8080"

    def test_url_without_auth(self):
        p = proxy_utils._parse_proxy_line("1.2.3.4:8080")
        assert proxy_utils.format_proxy_url(p) == "http://1.2.3.4:8080"

    def test_browser_format_strips_auth(self):
        """Chrome's --proxy-server flag cannot carry credentials."""
        p = proxy_utils._parse_proxy_line("1.2.3.4:8080:alice:s3cret")
        out = proxy_utils.format_proxy_for_browser(p)
        assert out == "1.2.3.4:8080"
        assert "alice" not in out and "s3cret" not in out

    def test_round_trip(self):
        original = "http://alice:s3cret@1.2.3.4:8080"
        assert proxy_utils.format_proxy_url(proxy_utils._parse_proxy_line(original)) == original


class TestRedaction:
    def test_credentials_masked(self):
        out = proxy_utils.redact_proxy_url("http://alice:s3cret@1.2.3.4:8080")
        assert "alice" not in out and "s3cret" not in out
        assert "1.2.3.4:8080" in out

    def test_url_without_credentials_unchanged(self):
        assert proxy_utils.redact_proxy_url("http://1.2.3.4:8080") == "http://1.2.3.4:8080"
