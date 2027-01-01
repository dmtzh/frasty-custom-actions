import pytest
from jmespath.exceptions import JMESPathError, LexerError

from infrastructure.jmespathproxy import JmesPathInputResolver


class TestJmesPathInputResolver:
    """Unit tests for JmesPathInputResolver path resolution, including its quirks."""

    def test_at_resolves_whole_input(self):
        """'@' returns the entire DataDto as-is (identity)."""
        data = {"a": 1}
        resolver = JmesPathInputResolver(data)

        assert resolver("@") is data

    def test_simple_path(self):
        """A dotted path navigates nested keys."""
        resolver = JmesPathInputResolver({"a": {"b": [1, 2]}})

        assert resolver("a.b") == [1, 2]

    def test_path_parts_are_quoted_separately(self):
        """Each part is quoted independently, so 'a.b' navigates a->b, not the literal key 'a.b'."""
        resolver = JmesPathInputResolver({"a.b": 1, "a": {"b": 2}})

        assert resolver("a.b") == 2

    def test_missing_key_returns_none(self):
        """A path with no matching key resolves to None."""
        resolver = JmesPathInputResolver({"a": 1})

        assert resolver("b") is None

    def test_at_dot_is_root_navigation(self):
        """A leading '@' is the root marker: '@.foo' navigates 'foo' from the input root, not a literal '@' key."""
        resolver = JmesPathInputResolver({"@": {"foo": 1}, "foo": 99})

        assert resolver("@.foo") == 99

    def test_at_dot_navigates_from_root(self):
        """'@.a' on a dict without a literal '@' key resolves 'a' from the root."""
        resolver = JmesPathInputResolver({"a": [10, 20]})

        assert resolver("@.a") == [10, 20]

    def test_whitespace_in_path_parts_is_stripped(self):
        """Path parts are stripped before quoting, so 'a . b' resolves like 'a.b'."""
        resolver = JmesPathInputResolver({"a": {"b": 1}})

        assert resolver("a . b") == 1

    def test_empty_path_returns_none(self):
        """Empty path '' becomes parts [''] -> expression '""' -> empty-key lookup -> None."""
        resolver = JmesPathInputResolver({"a": 1})

        assert resolver("") is None

    def test_embedded_double_quote_raises_jmespath_parse_error(self):
        """An unescaped quote in a path breaks the expression; the parse error propagates.

        Only reachable via direct calls: the {{param}} template regex [\\w.@]+ excludes quotes.
        """
        resolver = JmesPathInputResolver({"a": 1})

        with pytest.raises(JMESPathError):
            resolver('a"b')

    def test_empty_path_part_returns_none(self):
        """Path 'a..b' yields expression '"a".""."b"' -> nested empty-key lookup -> None."""
        resolver = JmesPathInputResolver({"a": {"b": 1}})

        assert resolver("a..b") is None

    def test_list_index_path_navigates(self):
        """'a[0]' carries jmespath syntax, so it passes through as a raw expression: index navigation."""
        resolver = JmesPathInputResolver({"a": [10, 20]})

        assert resolver("a[0]") == 10

    def test_function_call_expression(self):
        """A jmespath function call resolves as a raw expression, not a literal key."""
        resolver = JmesPathInputResolver({"a": [1, 2, 3]})

        assert resolver("length(a)") == 3

    def test_filter_projection_expression(self):
        """A filter projection resolves as a raw expression over the list."""
        resolver = JmesPathInputResolver({"a": [{"b": "c"}, {"b": "d"}]})

        assert resolver("a[?b=='c'].b") == ["c"]

    def test_hyphenated_key_uses_raw_expression_semantics(self):
        """A hyphen is not a jmespath token, so 'a-b' is an expression that raises LexerError (caller owns the fail-safe)."""
        resolver = JmesPathInputResolver({"a-b": 1, "a": {"b": 2}})

        with pytest.raises(LexerError):
            resolver("a-b")

    def test_non_dict_list_input_with_at_returns_list(self):
        """Non-dict (list) input with '@' returns the list as-is; dotted paths follow jmespath."""
        data = [1, 2]
        resolver = JmesPathInputResolver(data)

        assert resolver("@") is data