"""Characterization tests for GetContentFromHtmlHandler.validate_config.

These tests pin the CURRENT behavior of actions/getcontentfromhtml.py
(including known quirks) so the Phase-2 refactor can be verified without
modifying them. Selector-level error assertions use substrings because the
refactor adds `selectors[{idx}]` prefixes (CFG-3) to nested selector errors.
"""

from typing import Any

from actions.getcontentfromhtml import GetContentFromHtmlConfigSelector, GetContentFromHtmlHandler
from shared.utils.parse import DefaultValue


def selector_field(selector: Any, name: str) -> Any:
    """
    Read a selector attribute across the refactor boundary.

    Pre-refactor the class stores private ``_selector`` / ``_output_name`` /
    ``_default_value`` attributes; post-refactor it exposes the same names as
    public frozen-dataclass fields. This helper lets the characterization
    tests stay byte-identical across both representations.
    """
    if hasattr(selector, name):
        return getattr(selector, name)
    return getattr(selector, f"_{name}")


class TestGetContentFromHtmlConfigParsing:
    """Tests for GetContentFromHtmlConfig parsing via handler.validate_config."""

    def test_css_only_selector_is_valid(self):
        """C1: a css-only selector yields a valid config with CssSelector, no output_name, no default."""
        result = GetContentFromHtmlHandler().validate_config({"selectors": [{"css": "h1"}]})

        assert result.is_ok()
        assert result.ok.return_empty_result is False
        selector = result.ok.selectors[0]
        assert isinstance(selector_field(selector, "selector"), GetContentFromHtmlConfigSelector.CssSelector)
        assert selector_field(selector, "output_name") is None
        assert selector_field(selector, "default_value") is None

    def test_regex_only_and_xpath_only_selectors_are_valid(self):
        """C2: regex-only and xpath-only selectors are each valid."""
        handler = GetContentFromHtmlHandler()

        regex_result = handler.validate_config({"selectors": [{"regex": "r"}]})
        assert regex_result.is_ok()
        assert isinstance(selector_field(regex_result.ok.selectors[0], "selector"), GetContentFromHtmlConfigSelector.RegexSelector)

        xpath_result = handler.validate_config({"selectors": [{"xpath": "//x"}]})
        assert xpath_result.is_ok()
        assert isinstance(selector_field(xpath_result.ok.selectors[0], "selector"), GetContentFromHtmlConfigSelector.XPathSelector)

    def test_first_present_selector_key_wins(self):
        """C3: when css/regex/xpath are all present, the first present key (css) wins (or-chain precedence)."""
        result = GetContentFromHtmlHandler().validate_config({"selectors": [{"css": "h1", "regex": "r", "xpath": "//x"}]})

        assert result.is_ok()
        assert isinstance(selector_field(result.ok.selectors[0], "selector"), GetContentFromHtmlConfigSelector.CssSelector)

    def test_empty_css_string_stops_dispatch_with_css_error(self):
        """C4 quirk: an empty 'css' value stops the selector dispatch with a css error (no fall-through to regex).

        The expression Result has no __bool__/__len__, so the Error Result is
        always truthy and the or-chain stops there. Substring assertion stays
        green when the refactor prefixes the error with selectors[0].
        """
        result = GetContentFromHtmlHandler().validate_config({"selectors": [{"css": "", "regex": "r"}]})

        assert result.is_error()
        assert "css' value '' is invalid" in result.error

    def test_selector_without_any_query_reports_missing(self):
        """C5: a selector dict without css/regex/xpath reports 'css/regex/xpath' is missing (substring: no prefix pin)."""
        result = GetContentFromHtmlHandler().validate_config({"selectors": [{}]})

        assert result.is_error()
        assert "css/regex/xpath" in result.error

    def test_non_dict_selector_reports_indexed_invalid(self):
        """C6: a non-dict selector entry reports 'selectors[0]' value 5 is invalid."""
        result = GetContentFromHtmlHandler().validate_config({"selectors": [5]})

        assert result.is_error()
        assert result.error == "'selectors[0]' value 5 is invalid"

    def test_empty_selectors_list_is_invalid(self):
        """C7: an empty selectors list is invalid ('selectors' value [] is invalid)."""
        result = GetContentFromHtmlHandler().validate_config({"selectors": []})

        assert result.is_error()
        assert result.error == "'selectors' value [] is invalid"

    def test_missing_selectors_is_reported(self):
        """C7: a config without 'selectors' reports 'selectors' is missing."""
        result = GetContentFromHtmlHandler().validate_config({})

        assert result.is_error()
        assert result.error == "'selectors' is missing"

    def test_empty_output_name_is_invalid(self):
        """C8: an empty output_name inside a selector is invalid (substring: prefix added by refactor)."""
        result = GetContentFromHtmlHandler().validate_config({"selectors": [{"css": "h1", "output_name": ""}]})

        assert result.is_error()
        assert "output_name' value '' is invalid" in result.error

    def test_default_value_absent_vs_explicit_null(self):
        """C9: absent default_value parses to None; explicit null parses to DefaultValue(None)."""
        handler = GetContentFromHtmlHandler()

        absent_result = handler.validate_config({"selectors": [{"css": "h1"}]})
        assert absent_result.is_ok()
        assert selector_field(absent_result.ok.selectors[0], "default_value") is None

        null_result = handler.validate_config({"selectors": [{"css": "h1", "default_value": None}]})
        assert null_result.is_ok()
        default_value = selector_field(null_result.ok.selectors[0], "default_value")
        assert isinstance(default_value, DefaultValue)
        assert default_value.value is None

    def test_return_empty_result_bool_parsing(self):
        """C10: return_empty_result accepts parse_bool_str values ('yes'/'true' -> True); 'maybe' is invalid."""
        handler = GetContentFromHtmlHandler()

        yes_result = handler.validate_config({"selectors": [{"css": "h1"}], "return_empty_result": "yes"})
        assert yes_result.is_ok()
        assert yes_result.ok.return_empty_result is True

        true_result = handler.validate_config({"selectors": [{"css": "h1"}], "return_empty_result": "true"})
        assert true_result.is_ok()
        assert true_result.ok.return_empty_result is True

        maybe_result = handler.validate_config({"selectors": [{"css": "h1"}], "return_empty_result": "maybe"})
        assert maybe_result.is_error()
        assert "return_empty_result' value 'maybe' is invalid" in maybe_result.error

    def test_multiple_invalid_fields_accumulate_joined(self):
        """C11: independent invalid fields accumulate and are joined with ', '."""
        result = GetContentFromHtmlHandler().validate_config(
            {"selectors": [{"css": "h1", "output_name": ""}], "return_empty_result": "maybe"}
        )

        assert result.is_error()
        assert "output_name' value '' is invalid" in result.error
        assert "return_empty_result' value 'maybe' is invalid" in result.error
        assert ", " in result.error

    def test_error_is_formatted_string(self):
        """C12: any invalid config yields a formatted error string (H-3, format_value_errors)."""
        result = GetContentFromHtmlHandler().validate_config({"selectors": [5]})

        assert result.is_error()
        assert isinstance(result.error, str)