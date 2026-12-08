import pytest

from actions.normalizetext import NormalizeTextConfig, NormalizeTextHandler
from shared.completedresult import CompletedWith
from shared.utils.parse import NonEmptyStr

class TestNormalizeTextHandlerValidateConfig:
    """Tests for NormalizeTextHandler.validate_config method."""

    def test_validate_config_valid(self):
        """Should return Ok config for valid raw config."""
        handler = NormalizeTextHandler()
        result = handler.validate_config({"field_name": "content"})

        assert result.is_ok()
        assert isinstance(result.ok, NormalizeTextConfig)
        assert result.ok.field_name == "content"

    def test_validate_config_invalid_returns_formatted_errors(self):
        """Should return formatted error string for invalid config."""
        handler = NormalizeTextHandler()
        result = handler.validate_config({"field_name": ""})

        assert result.is_error()
        assert isinstance(result.error, str)
        assert "'field_name' value '' is invalid" in result.error

class TestNormalizeTextHandlerHandle:
    """Tests for NormalizeTextHandler.handle business logic."""

    @pytest.fixture
    def handler(self):
        return NormalizeTextHandler()

    @pytest.fixture
    def config(self):
        return NormalizeTextConfig(field_name=NonEmptyStr("content"))

    # --- Happy path ---

    async def test_html_normalization_applied(self, handler, config):
        """Should normalize HTML in config.field_name and preserve other keys."""
        input_list = [{"content": "<p>Hello <b>World</b></p>", "id": 1}]

        validated_input_list_res = handler.validate_input(config, input_list)
        assert validated_input_list_res.is_ok()
        result = await handler.handle(config, validated_input_list_res.ok)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"content": "Hello World", "id": 1}]

    async def test_list_normalization(self, handler, config):
        """Should apply list/br normalization rules to the field value."""
        input_list = [{"content": "<ul><li>Item 1</li><li>Item 2</li></ul>", "id": 1}]

        validated_input_list_res = handler.validate_input(config, input_list)
        assert validated_input_list_res.is_ok()
        result = await handler.handle(config, validated_input_list_res.ok)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"content": ": Item 1; Item 2.", "id": 1}]

    # --- Field missing / None pass-through ---

    async def test_field_missing_passes_through(self, handler, config):
        """Should pass the dto through unchanged when field_name is missing."""
        input_list = [{"id": 1}]

        validated_input_list_res = handler.validate_input(config, input_list)
        assert validated_input_list_res.is_ok()
        result = await handler.handle(config, validated_input_list_res.ok)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"id": 1}]

    async def test_field_none_passes_through(self, handler, config):
        """Should pass the dto through unchanged when field_name is None."""
        input_list = [{"content": None, "id": 1}]

        validated_input_list_res = handler.validate_input(config, input_list)
        assert validated_input_list_res.is_ok()
        result = await handler.handle(config, validated_input_list_res.ok)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"content": None, "id": 1}]

    # --- Empty input (H-2 fix) ---

    async def test_empty_input_returns_nodata(self, handler, config):
        """Should return NoData for empty input instead of Data([])."""
        result = await handler.handle(config, [])

        assert type(result) is CompletedWith.NoData

    # --- Immutability (PAT-2 fix) ---

    async def test_input_dto_not_mutated(self, handler, config):
        """Should leave the caller's input dto untouched after handle."""
        input_dto = {"content": "<p>Hello</p>", "id": 1}
        input_list = [input_dto]

        validated_input_list_res = handler.validate_input(config, input_list)
        assert validated_input_list_res.is_ok()
        result = await handler.handle(config, validated_input_list_res.ok)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"content": "Hello", "id": 1}]
        # The original dto still holds the raw string and the same object identity.
        assert input_list[0] is input_dto
        assert input_dto["content"] == "<p>Hello</p>"

    # --- Per-item error localization (H-3/PAT-1 fix) ---

    def test_non_string_field_value_error_with_index_prefix(self, handler, config):
        """Should report a formatted error with input_data[{idx}] prefix for non-string values."""
        input_list = [{"content": 123, "id": 1}]

        validated_input_list_res = handler.validate_input(config, input_list)
        
        assert validated_input_list_res.is_error()
        assert validated_input_list_res.error == "'input_data[0].content' value 123 is invalid"

    def test_error_names_correct_index_for_later_item(self, handler, config):
        """Should name the right index when the bad item is not the first one."""
        input_list = [
            {"content": "<p>Good</p>", "id": 1},
            {"content": 42, "id": 2},
        ]

        validated_input_list_res = handler.validate_input(config, input_list)

        assert validated_input_list_res.is_error()
        assert validated_input_list_res.error == "'input_data[1].content' value 42 is invalid"

    def test_multiple_bad_items_accumulate_errors(self, handler, config):
        """Should accumulate prefixed errors from every bad item."""
        input_list = [
            {"content": 1, "id": 1},
            {"content": "ok", "id": 2},
            {"content": 3, "id": 3},
        ]

        validated_input_list_res = handler.validate_input(config, input_list)

        assert validated_input_list_res.is_error()
        assert validated_input_list_res.error == "'input_data[0].content' value 1 is invalid, 'input_data[2].content' value 3 is invalid"