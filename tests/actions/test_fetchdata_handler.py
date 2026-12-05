import asyncio

import pytest
from expression import Result

from actions.fetchdata.config import DefaultValue, FetchDataConfig
from actions.fetchdata.handler import FetchDataHandler, FetchDataInput
from shared.completedresult import CompletedWith
from shared.customtypes import Error
from shared.pipeline.actionhandler import DataDto
from shared.utils.parse import NonEmptyStr


def make_config(
    storage_name: str = "storage",
    id_field_name: str = "id",
    output_field_name: str = "fetched",
    default_value: object | None = None,
    fail_on_missing: bool = False,
    return_empty_result: bool = False,
) -> FetchDataConfig:
    return FetchDataConfig(
        storage_name=NonEmptyStr(storage_name),
        id_field_name=NonEmptyStr(id_field_name),
        output_field_name=NonEmptyStr(output_field_name),
        default_value=(DefaultValue(default_value) if default_value is not None else None),
        fail_on_missing=fail_on_missing,
        return_empty_result=return_empty_result,
    )


def make_get_client(store: dict[str, dict]):
    """Build a get_client callable backed by `store`.

    Tracks every requested ID so tests can assert deduplication behaviour.
    """
    request_log: list[str] = []

    def get_client(name: NonEmptyStr) -> Result:
        async def client(id_value: str):
            request_log.append(str(id_value))
            # StorageClient returns Result[data | None, err]: Ok(value) when found,
            # Ok(None) when the ID is absent from storage.
            if id_value in store:
                return Result.Ok(store[id_value])
            return Result.Ok(None)

        return Result.Ok(client)

    return get_client, request_log


def run_handler(handler: FetchDataHandler, config: FetchDataConfig, dto_list: list[DataDto]):
    validated = handler.validate_input(config, dto_list)
    assert validated.is_ok()
    return asyncio.run(handler.handle(config, validated.ok))


def dto(id_value: str, **extra: object) -> DataDto:
    data: DataDto = {"id": id_value}
    for k, v in extra.items():
        data[k] = v
    return data


class TestFetchDataHandlerValidateInput:
    """Tests for FetchDataHandler.validate_input."""

    @pytest.fixture
    def config(self) -> FetchDataConfig:
        return make_config(id_field_name="id")

    def _handler(self, config: FetchDataConfig) -> FetchDataHandler:
        return FetchDataHandler(lambda _: Result.Ok(None))

    def test_valid_input_returns_wrapped_items(self, config: FetchDataConfig):
        items = self._handler(config).validate_input(config, [dto("1"), dto("2")]).ok

        assert len(items) == 2
        assert all(isinstance(item, FetchDataInput) for item in items)
        assert items[0].id_value == "1"
        assert items[0].data == dto("1")

    def test_missing_id_field_returns_error_with_index(self, config: FetchDataConfig):
        result = self._handler(config).validate_input(config, [dto("1"), {"name": "no-id"}])

        assert result.is_error()
        assert result.error is not None

    def test_empty_input_returns_empty_list(self, config: FetchDataConfig):
        result = self._handler(config).validate_input(config, [])
        assert result.is_ok()
        assert result.ok == []


class TestFetchDataHandlerHandleSuccess:
    """Tests for the enrichment workflow."""

    def test_enriches_with_fetched_data(self):
        store = {"1": {"name": "Alice"}, "2": {"name": "Bob"}}
        get_client, _ = make_get_client(store)
        handler = FetchDataHandler(get_client)
        config = make_config(id_field_name="id", output_field_name="fetched")

        result = run_handler(handler, config, [dto("1"), dto("2")])

        assert isinstance(result, CompletedWith.Data)
        assert result.data[0] == {"id": "1", "fetched": {"name": "Alice"}}
        assert result.data[1] == {"id": "2", "fetched": {"name": "Bob"}}

    def test_deduplicates_ids(self):
        store = {"1": {"name": "Alice"}}
        get_client, request_log = make_get_client(store)
        handler = FetchDataHandler(get_client)
        config = make_config(id_field_name="id", output_field_name="fetched")

        run_handler(handler, config, [dto("1"), dto("1"), dto("1")])

        # The same ID appears 3x in input but is fetched only once.
        assert request_log.count("1") == 1

    def test_missing_id_without_default_not_added(self):
        store = {"1": {"name": "Alice"}}
        get_client, _ = make_get_client(store)
        handler = FetchDataHandler(get_client)
        config = make_config(id_field_name="id", output_field_name="fetched")

        result = run_handler(handler, config, [dto("1"), dto("ghost")])

        assert isinstance(result, CompletedWith.Data)
        assert result.data[0] == {"id": "1", "fetched": {"name": "Alice"}}
        # No default_value -> original structure preserved (no 'fetched' key).
        assert result.data[1] == {"id": "ghost"}

    def test_missing_id_with_default_added(self):
        store = {"1": {"name": "Alice"}}
        get_client, _ = make_get_client(store)
        handler = FetchDataHandler(get_client)
        config = make_config(
            id_field_name="id",
            output_field_name="fetched",
            default_value="fallback",
        )

        result = run_handler(handler, config, [dto("1"), dto("ghost")])

        assert isinstance(result, CompletedWith.Data)
        assert result.data[0] == {"id": "1", "fetched": {"name": "Alice"}}
        assert result.data[1] == {"id": "ghost", "fetched": "fallback"}

    def test_fail_on_missing_yields_error(self):
        store = {"1": {"name": "Alice"}}
        get_client, _ = make_get_client(store)
        handler = FetchDataHandler(get_client)
        config = make_config(id_field_name="id", output_field_name="fetched", fail_on_missing=True)

        result = run_handler(handler, config, [dto("1"), dto("ghost")])

        assert isinstance(result, CompletedWith.Error)
        assert "ghost" in result.message

    def test_empty_input_returns_nodata(self):
        get_client, _ = make_get_client({})
        handler = FetchDataHandler(get_client)
        config = make_config()

        result = run_handler(handler, config, [])
        assert isinstance(result, CompletedWith.NoData)

    def test_empty_input_returns_data_when_return_empty_result(self):
        get_client, _ = make_get_client({})
        handler = FetchDataHandler(get_client)
        config = make_config(return_empty_result=True)

        result = run_handler(handler, config, [])
        assert isinstance(result, CompletedWith.Data)
        assert result.data == []

    def test_storage_client_resolution_error(self):
        def get_client(name: NonEmptyStr) -> Result:
            return Result.Error(Error(f"no storage '{name}'"))

        handler = FetchDataHandler(get_client)
        config = make_config()

        result = run_handler(handler, config, [dto("1")])

        assert isinstance(result, CompletedWith.Error)
        assert "Get storage client error" in result.message
