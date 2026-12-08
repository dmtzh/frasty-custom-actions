from actions.normalizetext import NormalizeTextConfig
from shared.validation import ValueInvalid, ValueMissing


class TestNormalizeTextConfigFromDict:
    """Tests for NormalizeTextConfig.from_dict validation logic."""

    def test_valid_minimal_config(self):
        """Should parse field_name from a minimal config."""
        data = {"field_name": "content"}
        result = NormalizeTextConfig.from_dict(data)

        assert result.is_ok()
        assert result.ok.field_name == "content"

    def test_missing_field_name_returns_value_missing(self):
        """Should return ValueMissing('field_name') when field_name is absent."""
        result = NormalizeTextConfig.from_dict({})

        assert result.is_error()
        err = result.error[0]
        assert isinstance(err, ValueMissing)
        assert err.name == "field_name"

    def test_empty_field_name_returns_value_invalid(self):
        """Should return ValueInvalid('field_name', '') when field_name is empty."""
        data = {"field_name": ""}
        result = NormalizeTextConfig.from_dict(data)

        assert result.is_error()
        err = result.error[0]
        assert isinstance(err, ValueInvalid)
        assert err.name == "field_name"
        assert err.value == ""