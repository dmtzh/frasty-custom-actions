import pytest
from unittest.mock import MagicMock

from actions.filternewdata.config import FilterNewDataConfig, CompareTo
from actions.filternewdata.handler import (
    FilterNewDataHandler,
    ProjectedDataDto,
    _create_strategies,
)
from actions.filternewdata.previousdatastore import PreviousDataStore
from actions.filternewdata.projection import create_projection_resolver
from shared.pipeline.actionhandler import DataDto
from shared.utils.parse import NonEmptyStr

@pytest.fixture
def mock_previous_data_store() -> MagicMock:
    """Create a mock PreviousDataStore for handler tests."""
    store = MagicMock(spec=PreviousDataStore)
    return store

@pytest.fixture
def handler(mock_previous_data_store: MagicMock) -> FilterNewDataHandler:
    """Create a FilterNewDataHandler with mocked storage."""
    return FilterNewDataHandler(mock_previous_data_store)


class TestFilterNewDataHandlerValidateConfig:
    """Tests for FilterNewDataHandler.validate_config."""

    def test_valid_config_returns_ok(self, handler: FilterNewDataHandler):
        """Valid config returns Result.Ok with FilterNewDataConfig."""
        raw_config = {"set_name": "my_set"}
        result = handler.validate_config(raw_config)
        
        assert result.is_ok()
        config = result.ok
        assert isinstance(config, FilterNewDataConfig)
        assert config.set_name == "my_set"
        assert config.compare_to == CompareTo.ALL

    def test_invalid_config_returns_formatted_error(self, handler: FilterNewDataHandler):
        """Invalid config returns a formatted error string."""
        raw_config = {"set_name": ""}
        result = handler.validate_config(raw_config)
        
        assert result.is_error()
        # format_value_errors transforms tuple[ValueErr, ...] into formatted representation
        error = result.error
        assert error is not None

    def test_multiple_errors_are_formatted(self, handler: FilterNewDataHandler):
        """Multiple errors are accumulated and formatted."""
        raw_config = {"set_name": "", "compare_to": "UNKNOWN"}
        result = handler.validate_config(raw_config)
        
        assert result.is_error()
        error = result.error
        assert error is not None


class TestFilterNewDataHandlerValidateInput:
    """Tests for FilterNewDataHandler.validate_input."""

    @pytest.fixture
    def identity_config(self) -> FilterNewDataConfig:
        """Config with identity projection (no projection)."""
        resolver = create_projection_resolver(None).ok
        return FilterNewDataConfig(
            set_name=NonEmptyStr("my_set"),
            compare_to=CompareTo.ALL,
            resolver=resolver,
        )

    @pytest.fixture
    def projection_config(self) -> FilterNewDataConfig:
        """Config with projection on 'user.id'."""
        resolver = create_projection_resolver(NonEmptyStr("user.id")).ok
        return FilterNewDataConfig(
            set_name=NonEmptyStr("my_set"),
            compare_to=CompareTo.ALL,
            resolver=resolver,
        )

    def test_valid_input_with_identity_projection(self, handler: FilterNewDataHandler, identity_config: FilterNewDataConfig):
        """Valid input with identity projection returns Ok."""
        dto_list: list[DataDto] = [
            {"id": "1", "name": "Alice"},
            {"id": "2", "name": "Bob"},
        ]
        result = handler.validate_input(identity_config, dto_list)
        
        assert result.is_ok()
        projected_input = result.ok
        assert len(projected_input) == 2
        assert all(isinstance(item, ProjectedDataDto) for item in projected_input)
        # Identity projection: dto == projection
        assert projected_input[0].dto == projected_input[0].projection
        assert projected_input[1].dto == projected_input[1].projection

    def test_valid_input_with_projection(self, handler: FilterNewDataHandler, projection_config: FilterNewDataConfig):
        """Valid input with projection returns Ok with projected data."""
        dto_list: list[DataDto] = [
            {"id": "1", "user": {"id": "u1"}},
            {"id": "2", "user": {"id": "u2"}},
        ]
        result = handler.validate_input(projection_config, dto_list)
        
        assert result.is_ok()
        projected_input = result.ok
        assert len(projected_input) == 2
        # Projection wraps scalar in {"value": ...}
        assert projected_input[0].projection == {"value": "u1"}
        assert projected_input[1].projection == {"value": "u2"}

    def test_invalid_input_projection_error(self, handler: FilterNewDataHandler, projection_config: FilterNewDataConfig):
        """Missing projection field returns a formatted error with the item index."""
        dto_list: list[DataDto] = [
            {"id": "1"},  # Missing 'user' field
        ]
        result = handler.validate_input(projection_config, dto_list)
        
        assert result.is_error()
        error = result.error
        assert "input_data[0]" in error

    def test_invalid_input_projection_error_characterization(self, handler: FilterNewDataHandler, projection_config: FilterNewDataConfig):
        """Contract pin: projection failure formats via format_value_processing_errors —
        localized path, cause message, no nested repr."""
        dto_list: list[DataDto] = [
            {"id": "1"},  # Missing 'user' field
        ]
        result = handler.validate_input(projection_config, dto_list)

        assert result.is_error()
        assert result.error == (
            "'input_data[0]' processing failed: "
            "projection returned None (field may be missing or value is null) "
            "(value: {'id': '1'}, operation: apply projection user.id)"
        )

    def test_multiple_projection_errors_accumulated(self, handler: FilterNewDataHandler, projection_config: FilterNewDataConfig):
        """Multiple projection errors are accumulated with their indices."""
        dto_list: list[DataDto] = [
            {"id": "1"},  # Missing 'user' field
            {"id": "2"},  # Missing 'user' field
        ]
        result = handler.validate_input(projection_config, dto_list)
        
        assert result.is_error()
        error = result.error
        assert "input_data[0]" in error
        assert "input_data[1]" in error

    def test_multiple_projection_errors_characterization(self, handler: FilterNewDataHandler, projection_config: FilterNewDataConfig):
        """Contract pin: both indices appear, order-preserving, via format_value_processing_errors."""
        dto_list: list[DataDto] = [
            {"id": "1"},  # Missing 'user' field
            {"id": "2"},  # Missing 'user' field
        ]
        result = handler.validate_input(projection_config, dto_list)

        assert result.is_error()
        assert result.error == (
            "'input_data[0]' processing failed: "
            "projection returned None (field may be missing or value is null) "
            "(value: {'id': '1'}, operation: apply projection user.id), "
            "'input_data[1]' processing failed: "
            "projection returned None (field may be missing or value is null) "
            "(value: {'id': '2'}, operation: apply projection user.id)"
        )

    def test_empty_input_returns_ok(self, handler: FilterNewDataHandler, identity_config: FilterNewDataConfig):
        """Empty input list returns Ok with empty list."""
        dto_list: list[DataDto] = []
        result = handler.validate_input(identity_config, dto_list)
        
        assert result.is_ok()
        assert result.ok == []

    def test_mixed_valid_and_invalid_input(self, handler: FilterNewDataHandler, projection_config: FilterNewDataConfig):
        """Mixed valid and invalid input accumulates errors only."""
        dto_list: list[DataDto] = [
            {"id": "1", "user": {"id": "u1"}},  # Valid
            {"id": "2"},  # Invalid: missing 'user' field
        ]
        result = handler.validate_input(projection_config, dto_list)
        
        assert result.is_error()
        error = result.error
        assert "input_data[1]" in error


class TestFilterNewDataStrategyDispatch:
    """Pure dispatch tests for _create_strategies / get_strategy (no storage invoked)."""

    @pytest.fixture
    def get_strategy(self, mock_previous_data_store: MagicMock):
        return _create_strategies(mock_previous_data_store)

    def test_get_strategy_returns_distinct_callable_per_member(self, get_strategy):
        """Each CompareTo member maps to a distinct strategy function."""
        strategies = [get_strategy(member) for member in CompareTo]
        assert len(set(id(s) for s in strategies)) == len(CompareTo)

    def test_get_strategy_is_deterministic(self, get_strategy):
        """Repeated lookups of the same member return the same callable."""
        assert get_strategy(CompareTo.ALL) is get_strategy(CompareTo.ALL)
        assert get_strategy(CompareTo.LAST) is get_strategy(CompareTo.LAST)
        assert get_strategy(CompareTo.ALL_READONLY) is get_strategy(CompareTo.ALL_READONLY)
        assert get_strategy(CompareTo.LAST_READONLY) is get_strategy(CompareTo.LAST_READONLY)
