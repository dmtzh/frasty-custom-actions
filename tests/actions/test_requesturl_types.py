import pytest

from actions.requesturl import HttpMethod, Url


class TestUrlParse:
    """Tests for Url.parse (public API also consumed by sendtoviberchannel config)."""

    def test_none_returns_none(self):
        """Should return None for a None input."""
        assert Url.parse(None) is None # type: ignore

    def test_empty_string_returns_none(self):
        """Should return None for an empty string."""
        assert Url.parse("") is None

    def test_whitespace_only_returns_none(self):
        """Should return None for a whitespace-only string."""
        assert Url.parse("   ") is None

    def test_missing_scheme_returns_none(self):
        """Should return None when the URL has no scheme."""
        assert Url.parse("example.com") is None

    def test_missing_netloc_returns_none(self):
        """Should return None when the URL has a scheme but no network location."""
        assert Url.parse("https://") is None

    def test_ftp_scheme_returns_none(self):
        """Should return None for a non-http(s) scheme."""
        assert Url.parse("ftp://example.com") is None

    def test_http_url_is_parsed(self):
        """Should parse an http URL and store its value."""
        url = Url.parse("http://example.com/path")

        assert url is not None
        assert url.value == "http://example.com/path"

    def test_https_url_is_parsed(self):
        """Should parse an https URL and store its value."""
        url = Url.parse("https://example.com")

        assert url is not None
        assert url.value == "https://example.com"

    def test_uppercase_scheme_is_accepted(self):
        """Should accept an uppercase scheme (urlparse lowercases it)."""
        url = Url.parse("HTTPS://Example.COM")

        assert url is not None
        assert url.value == "HTTPS://Example.COM"

    def test_stores_stripped_url(self):
        """Quirk: surrounding whitespace is trimmed before the URL is stored."""
        url = Url.parse("  https://example.com  ")

        assert url is not None
        assert url.value == "https://example.com"

    def test_str_returns_url_value(self):
        """Should render the stored (stripped) URL string."""
        url = Url.parse("https://example.com")

        assert str(url) == "https://example.com"

    def test_non_str_input_raises_attribute_error(self):
        """Quirk: non-str input reaches .strip() and raises AttributeError."""
        with pytest.raises(AttributeError):
            Url.parse(123) # type: ignore


class TestHttpMethodParse:
    """Tests for HttpMethod.parse (public API also consumed by sendtoviberchannel config)."""

    def test_none_returns_none(self):
        """Should return None for a None input."""
        assert HttpMethod.parse(None) is None # type: ignore

    def test_get_is_case_insensitive_and_stripped(self):
        """Should accept ' get ' as GET (strip + casefold)."""
        assert HttpMethod.parse(" get ") == HttpMethod.GET

    def test_post_lowercase_is_accepted(self):
        """Should accept a lowercase 'post' as POST."""
        assert HttpMethod.parse("post") == HttpMethod.POST

    def test_unknown_method_returns_none(self):
        """Should return None for an unknown method name."""
        assert HttpMethod.parse("PUT") is None

    def test_non_str_input_raises_attribute_error(self):
        """Quirk: non-str input reaches strip_and_lowercase -> .strip() -> AttributeError."""
        with pytest.raises(AttributeError):
            HttpMethod.parse(123) # type: ignore