import pytest

# Module under test
from actions.fetchdata.config import DefaultValue, FetchDataConfig

# Shared dependencies for assertions
from shared.validation import ValueMissing, ValueInvalid


class TestFetchDataConfigRequiredFields:
    """Tests for the three required NonEmptyStr fields."""

    def test_all_required_fields_success(self):
        """A config with all three required fields should parse successfully."""
        data = {
            "storage_name": "storage",
            "id_field_name": "id",
            "output_field_name": "fetched",
        }
        res = FetchDataConfig.from_dict(data)

        assert res.is_ok()
        config = res.ok
        assert config.storage_name == "storage"
        assert config.id_field_name == "id"
        assert config.output_field_name == "fetched"

    def test_missing_storage_name(self):
        """Missing 'storage_name' should yield ValueMissing."""
        data = {"id_field_name": "id", "output_field_name": "fetched"}
        res = FetchDataConfig.from_dict(data)

        assert res.is_error()
        assert any(isinstance(e, ValueMissing) and e.name == "storage_name" for e in res.error)

    def test_missing_id_field_name(self):
        """Missing 'id_field_name' should yield ValueMissing."""
        data = {"storage_name": "storage", "output_field_name": "fetched"}
        res = FetchDataConfig.from_dict(data)

        assert res.is_error()
        assert any(isinstance(e, ValueMissing) and e.name == "id_field_name" for e in res.error)

    def test_missing_output_field_name(self):
        """Missing 'output_field_name' should yield ValueMissing."""
        data = {"storage_name": "storage", "id_field_name": "id"}
        res = FetchDataConfig.from_dict(data)

        assert res.is_error()
        assert any(isinstance(e, ValueMissing) and e.name == "output_field_name" for e in res.error)

    def test_empty_string_fields_are_invalid(self):
        """Empty strings should be rejected as ValueInvalid."""
        data = {"storage_name": "", "id_field_name": "id", "output_field_name": "fetched"}
        res = FetchDataConfig.from_dict(data)

        assert res.is_error()
        assert any(isinstance(e, ValueInvalid) and e.name == "storage_name" for e in res.error)

    def test_accumulates_all_missing_errors(self):
        """All missing required fields should be accumulated, not fail-fast."""
        data = {}
        res = FetchDataConfig.from_dict(data)

        assert res.is_error()
        error_names = {e.name for e in res.error if hasattr(e, "name")}
        assert "storage_name" in error_names
        assert "id_field_name" in error_names
        assert "output_field_name" in error_names


class TestFetchDataConfigDefaults:
    """Tests for optional fields that fall back to defaults when absent."""

    def test_defaults_when_optional_fields_absent(self):
        """Omitted optional fields should use their default values."""
        data = {"storage_name": "storage", "id_field_name": "id", "output_field_name": "fetched"}
        res = FetchDataConfig.from_dict(data)

        assert res.is_ok()
        config = res.ok
        assert config.fail_on_missing is False
        assert config.return_empty_result is False
        assert config.default_value is None

    @pytest.mark.parametrize("value", ["true", "TRUE", "yes", "1"])
    def test_fail_on_missing_true_string(self, value):
        """'fail_on_missing' should accept truthy string representations."""
        data = {"storage_name": "s", "id_field_name": "id", "output_field_name": "fetched", "fail_on_missing": value}
        res = FetchDataConfig.from_dict(data)

        assert res.is_ok()
        assert res.ok.fail_on_missing is True

    @pytest.mark.parametrize("value", ["false", "no", "0"])
    def test_fail_on_missing_false_string(self, value):
        """'fail_on_missing' should accept falsy string representations."""
        data = {"storage_name": "s", "id_field_name": "id", "output_field_name": "fetched", "fail_on_missing": value}
        res = FetchDataConfig.from_dict(data)

        assert res.is_ok()
        assert res.ok.fail_on_missing is False

    @pytest.mark.parametrize("value", ["true", "yes"])
    def test_return_empty_result_true_string(self, value):
        """'return_empty_result' should accept truthy string representations."""
        data = {"storage_name": "s", "id_field_name": "id", "output_field_name": "fetched", "return_empty_result": value}
        res = FetchDataConfig.from_dict(data)

        assert res.is_ok()
        assert res.ok.return_empty_result is True

    def test_non_string_boolean_yields_value_invalid(self):
        """A native (non-string) value for a bool field should yield ValueInvalid."""
        data = {"storage_name": "s", "id_field_name": "id", "output_field_name": "fetched", "return_empty_result": True}
        res = FetchDataConfig.from_dict(data)

        assert res.is_error()
        assert any(isinstance(e, ValueInvalid) and e.name == "return_empty_result" for e in res.error)

    def test_invalid_fail_on_missing_type(self):
        """An invalid 'fail_on_missing' value should yield ValueInvalid."""
        data = {"storage_name": "s", "id_field_name": "id", "output_field_name": "fetched", "fail_on_missing": "maybe"}
        res = FetchDataConfig.from_dict(data)

        assert res.is_error()
        assert any(isinstance(e, ValueInvalid) and e.name == "fail_on_missing" for e in res.error)


class TestFetchDataConfigDefaultValue:
    """Tests for the sentinel 'default_value' field."""

    def test_absent_default_value_is_none(self):
        """Absence of 'default_value' should be None (sentinel, not explicitly set)."""
        data = {"storage_name": "s", "id_field_name": "id", "output_field_name": "fetched"}
        res = FetchDataConfig.from_dict(data)

        assert res.is_ok()
        assert res.ok.default_value is None

    def test_explicit_none_default_value(self):
        """An explicitly provided null should be wrapped in DefaultValue(None)."""
        data = {
            "storage_name": "s",
            "id_field_name": "id",
            "output_field_name": "fetched",
            "default_value": None,
        }
        res = FetchDataConfig.from_dict(data)

        assert res.is_ok()
        assert isinstance(res.ok.default_value, DefaultValue)
        assert res.ok.default_value.value is None

    def test_explicit_value_default_value(self):
        """An explicitly provided value should be wrapped in DefaultValue."""
        data = {
            "storage_name": "s",
            "id_field_name": "id",
            "output_field_name": "fetched",
            "default_value": "fallback",
        }
        res = FetchDataConfig.from_dict(data)

        assert res.is_ok()
        assert isinstance(res.ok.default_value, DefaultValue)
        assert res.ok.default_value.value == "fallback"

    def test_accumulates_config_errors(self):
        """Config with both a missing required field and an invalid optional field accumulates errors."""
        data = {"id_field_name": "id", "fail_on_missing": "bogus"}
        res = FetchDataConfig.from_dict(data)

        assert res.is_error()
        error_names = {e.name for e in res.error if hasattr(e, "name")}
        assert "storage_name" in error_names
        assert "output_field_name" in error_names
        assert "fail_on_missing" in error_names
