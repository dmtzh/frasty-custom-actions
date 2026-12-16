import pytest

from actions.contenttojson import ContentToJsonConfig, ContentToJsonHandler
from actions.getfromjson.config import (
    GetFromJsonFilter,
    GetFromJsonOperationConfig,
    GetFromJsonQuery,
    Mode,
    Operation,
    Parser,
)
from shared.validation import ValueInvalid, format_value_errors


class TestContentToJsonConfigFromDict:
    """Characterization tests for ContentToJsonConfig.from_dict (plan P8 + F2a fix)."""

    def test_minimal_config_defaults(self):
        """An empty config dict should parse with operations=None and return_empty_result=False."""
        result = ContentToJsonConfig.from_dict({})

        assert result.is_ok()
        assert result.ok.operations is None
        assert result.ok.return_empty_result is False

    def test_operations_absent_yields_none(self):
        """When 'operations' is absent, operations should be None (not an error)."""
        result = ContentToJsonConfig.from_dict({"return_empty_result": "true"})

        assert result.is_ok()
        assert result.ok.operations is None
        assert result.ok.return_empty_result is True

    def test_operations_valid_query_operation(self):
        """A single query operation should parse into a QUERY GetFromJsonOperationConfig with defaults."""
        result = ContentToJsonConfig.from_dict({"operations": [{"query": "$.a"}]})

        assert result.is_ok()
        operations = result.ok.operations
        assert operations is not None
        assert len(operations) == 1
        operation = operations[0]
        assert isinstance(operation, GetFromJsonOperationConfig)
        assert operation.operation == Operation.QUERY
        assert operation.parser == Parser.JMESPATH
        assert isinstance(operation.data, GetFromJsonQuery)
        assert operation.data.query == "$.a"
        assert operation.data.output_name is None
        assert operation.data.default_value is None
        assert operation.data.mode == Mode.SINGLE

    def test_operations_valid_filter_operation(self):
        """A single filter operation should parse into a FILTER GetFromJsonOperationConfig."""
        result = ContentToJsonConfig.from_dict({"operations": [{"filter": "a>1"}]})

        assert result.is_ok()
        operations = result.ok.operations
        assert operations is not None
        assert len(operations) == 1
        operation = operations[0]
        assert operation.operation == Operation.FILTER
        assert operation.parser == Parser.JMESPATH
        assert isinstance(operation.data, GetFromJsonFilter)
        assert operation.data == "a>1"

    def test_operations_empty_list_rejected(self):
        """An empty operations list should be rejected (P8 quirk: mirrors getfromjson's rule)."""
        result = ContentToJsonConfig.from_dict({"operations": []})

        assert result.is_error()
        assert format_value_errors(result.error) == "'operations' value [] is invalid"

    def test_operations_not_a_list_rejected(self):
        """A non-list operations value should be rejected as invalid."""
        result = ContentToJsonConfig.from_dict({"operations": "x"})

        assert result.is_error()
        assert format_value_errors(result.error) == "'operations' value 'x' is invalid"

    def test_operation_missing_query_and_filter(self):
        """An operation dict without query and filter should yield a '*' invalid error prefixed operations[0]."""
        result = ContentToJsonConfig.from_dict({"operations": [{}]})

        assert result.is_error()
        assert format_value_errors(result.error) == "'operations[0].*' value {} is invalid"

    def test_operation_both_query_and_filter(self):
        """An operation dict carrying both query and filter should be rejected (exclusivity)."""
        result = ContentToJsonConfig.from_dict({"operations": [{"query": "a", "filter": "b"}]})

        assert result.is_error()
        errors = result.error
        assert any(isinstance(err, ValueInvalid) and err.name == "operations[0].*" for err in errors)

    def test_operation_non_dict_element(self):
        """A non-dict element inside operations should be rejected with an operations[{idx}] prefix."""
        result = ContentToJsonConfig.from_dict({"operations": ["x"]})

        assert result.is_error()
        assert format_value_errors(result.error) == "'operations[0]' value 'x' is invalid"

    def test_multiple_operations_error_localization(self):
        """Errors from several bad operations should accumulate, each prefixed with its own index, in order."""
        result = ContentToJsonConfig.from_dict({"operations": [{}, {}]})

        assert result.is_error()
        assert format_value_errors(result.error) == (
            "'operations[0].*' value {} is invalid, 'operations[1].*' value {} is invalid"
        )

    def test_return_empty_result_defaults_false(self):
        """When 'return_empty_result' is absent, it should default to False."""
        result = ContentToJsonConfig.from_dict({"operations": [{"query": "$.a"}]})

        assert result.is_ok()
        assert result.ok.return_empty_result is False

    @pytest.mark.parametrize("raw_value,expected", [
        ("true", True),
        ("yes", True),
        ("1", True),
        ("TRUE", True),
        (" false ", False),
    ])
    def test_return_empty_result_parses_bool_strings(self, raw_value, expected):
        """parse_bool_str semantics: case-insensitive true/yes/1 and false/no/0 with stripping."""
        result = ContentToJsonConfig.from_dict({"return_empty_result": raw_value})

        assert result.is_ok()
        assert result.ok.return_empty_result is expected

    def test_return_empty_result_invalid(self):
        """A non-boolean string should yield ValueInvalid('return_empty_result', value)."""
        result = ContentToJsonConfig.from_dict({"return_empty_result": "maybe"})

        assert result.is_error()
        assert result.error == (ValueInvalid("return_empty_result", "maybe"),)

    def test_unknown_keys_ignored(self):
        """Extra keys in the raw config should not affect parsing."""
        result = ContentToJsonConfig.from_dict({
            "unknown_field": 123,
            "operations": [{"query": "$.a"}],
            "return_empty_result": "yes",
        })

        assert result.is_ok()
        assert result.ok.operations is not None
        assert len(result.ok.operations) == 1
        assert result.ok.return_empty_result is True

    def test_return_empty_result_error_not_duplicated(self):
        """F2a fix: a valid operations list plus an invalid bool must produce the
        return_empty_result error exactly once (previously duplicated via the
        whole-config GetFromJsonConfig.from_dict delegation)."""
        result = ContentToJsonConfig.from_dict({
            "operations": [{"query": "a"}],
            "return_empty_result": "maybe",
        })

        assert result.is_error()
        formatted = format_value_errors(result.error)
        assert formatted == "'return_empty_result' value 'maybe' is invalid"
        assert formatted.count("return_empty_result") == 1

    def test_both_fields_invalid_accumulates(self):
        """Invalid operations and an invalid bool should both be reported, operations error first."""
        result = ContentToJsonConfig.from_dict({
            "operations": [{}],
            "return_empty_result": "maybe",
        })

        assert result.is_error()
        assert format_value_errors(result.error) == (
            "'operations[0].*' value {} is invalid, 'return_empty_result' value 'maybe' is invalid"
        )


class TestContentToJsonConfigValidateConfig:
    """Characterization tests for ContentToJsonHandler.validate_config (public boundary)."""

    def test_validate_config_valid(self):
        """A valid raw dict should yield an Ok ContentToJsonConfig."""
        handler = ContentToJsonHandler()
        result = handler.validate_config({
            "operations": [{"query": "$.items"}],
            "return_empty_result": "true",
        })

        assert result.is_ok()
        assert isinstance(result.ok, ContentToJsonConfig)
        assert result.ok.return_empty_result is True
        assert result.ok.operations is not None
        assert len(result.ok.operations) == 1

    def test_validate_config_invalid_returns_formatted_errors(self):
        """An invalid raw dict should yield a formatted error string (format_value_errors output)."""
        handler = ContentToJsonHandler()
        result = handler.validate_config({"operations": []})

        assert result.is_error()
        assert isinstance(result.error, str)
        assert result.error == "'operations' value [] is invalid"

    def test_validate_config_empty_dict_ok(self):
        """An empty raw dict is valid: both fields are optional."""
        handler = ContentToJsonHandler()
        result = handler.validate_config({})

        assert result.is_ok()
        assert isinstance(result.ok, ContentToJsonConfig)
        assert result.ok.operations is None
        assert result.ok.return_empty_result is False