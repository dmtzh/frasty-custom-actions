"""Unit tests for the ``conditionaldecorator`` module.

These tests characterize the chunk-based conditional processing seam:
``split_into_chunks`` / ``merge_chunks`` helpers, ``ConditionalDecoratorConfig``
parsing, and the ``ConditionalDecorator`` factory-input wiring (config
validator, input validator, handler delegation).

Test doubles are recording handlers modeled on ``tests/test_customactionhandler.py``
(no mocks; dependencies injected through constructors and scripted results).
Async tests use native ``async def`` bodies — ``pytest.ini`` sets
``asyncio_mode = auto`` so no marker is required.
"""

from dataclasses import dataclass
from typing import Any

import pytest
from expression import Result

from conditionaldecorator import (
    PROCESS_IF_KEY,
    Chunk,
    ConditionalDecorator,
    ConditionalDecoratorConfig,
    merge_chunks,
    split_into_chunks,
)
from customactionhandler import CustomActionHandler
from shared.action import ActionName
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import Metadata, RunIdValue, StepIdValue
from shared.pipeline.actionhandler import ActionData, DataDto
from shared.utils.parse import NonEmptyStr


# ======================================================================
# Test doubles — recording handlers used to observe decorator delegation
# ======================================================================

@dataclass(frozen=True)
class _FakeConfig:
    prefix: str


@dataclass(frozen=True)
class _Record:
    value: str


class _RecordingListDtoHandler(CustomActionHandler[_FakeConfig, list[DataDto]]):
    """``D = list[DataDto]`` with a pass-through input validator.

    Returns scripted results when provided, otherwise echoes the input.
    """

    def __init__(self) -> None:
        self.handle_calls: list[tuple[_FakeConfig, list[DataDto]]] = []
        self.validate_input_calls: list[tuple[_FakeConfig, list[DataDto]]] = []
        self._scripted_results: list[CompletedResult] = []

    def script_results(self, *results: CompletedResult) -> None:
        self._scripted_results.extend(results)

    @property
    def action_name(self) -> ActionName:
        return ActionName("recordinglistdto")

    def validate_config(self, raw_config: dict[str, Any]) -> Result[_FakeConfig, Any]:
        prefix = raw_config.get("prefix")
        if isinstance(prefix, str) and prefix:
            return Result.Ok(_FakeConfig(prefix))
        return Result.Error("prefix is missing or empty")

    def validate_input(
        self, config: _FakeConfig, dto_list: list[DataDto]
    ) -> Result[list[DataDto], Any]:
        self.validate_input_calls.append((config, dto_list))
        return Result.Ok(dto_list)

    async def handle(self, config: _FakeConfig, input: list[DataDto]) -> CompletedResult:
        self.handle_calls.append((config, input))
        if self._scripted_results:
            return self._scripted_results.pop(0)
        return CompletedWith.Data(list(input))


class _RecordingRecordHandler(CustomActionHandler[_FakeConfig, list[_Record]]):
    """``D = list[_Record]``; the validator wraps each dto into a record."""

    def __init__(self) -> None:
        self.handle_calls: list[tuple[_FakeConfig, list[_Record]]] = []
        self.validate_input_calls: list[tuple[_FakeConfig, list[DataDto]]] = []

    @property
    def action_name(self) -> ActionName:
        return ActionName("recordingrecord")

    def validate_config(self, raw_config: dict[str, Any]) -> Result[_FakeConfig, Any]:
        prefix = raw_config.get("prefix")
        if isinstance(prefix, str) and prefix:
            return Result.Ok(_FakeConfig(prefix))
        return Result.Error("prefix is missing or empty")

    def validate_input(
        self, config: _FakeConfig, dto_list: list[DataDto]
    ) -> Result[list[_Record], Any]:
        self.validate_input_calls.append((config, dto_list))
        return Result.Ok([_Record(str(item.get("value", ""))) for item in dto_list])

    async def handle(self, config: _FakeConfig, input: list[_Record]) -> CompletedResult:
        self.handle_calls.append((config, input))
        return CompletedWith.Data([f"{config.prefix}:{record.value}" for record in input])


class _RecordingScalarHandler(CustomActionHandler[_FakeConfig, str]):
    """``D = str`` (scalar); the validator joins the dto values."""

    def __init__(self) -> None:
        self.handle_calls: list[tuple[_FakeConfig, str]] = []
        self.validate_input_calls: list[tuple[_FakeConfig, list[DataDto]]] = []

    @property
    def action_name(self) -> ActionName:
        return ActionName("recordingscalar")

    def validate_config(self, raw_config: dict[str, Any]) -> Result[_FakeConfig, Any]:
        prefix = raw_config.get("prefix")
        if isinstance(prefix, str) and prefix:
            return Result.Ok(_FakeConfig(prefix))
        return Result.Error("prefix is missing or empty")

    def validate_input(
        self, config: _FakeConfig, dto_list: list[DataDto]
    ) -> Result[str, Any]:
        self.validate_input_calls.append((config, dto_list))
        return Result.Ok("|".join(str(item.get("value", "")) for item in dto_list))

    async def handle(self, config: _FakeConfig, input: str) -> CompletedResult:
        self.handle_calls.append((config, input))
        return CompletedWith.Data(input.upper())


class _FailingListHandler(CustomActionHandler[_FakeConfig, list[DataDto]]):
    """``D = list[DataDto]`` whose input validator always fails."""

    def __init__(self) -> None:
        self.handle_calls: list[tuple[_FakeConfig, list[DataDto]]] = []
        self.validate_input_calls: list[tuple[_FakeConfig, list[DataDto]]] = []

    @property
    def action_name(self) -> ActionName:
        return ActionName("failinglist")

    def validate_config(self, raw_config: dict[str, Any]) -> Result[_FakeConfig, Any]:
        prefix = raw_config.get("prefix")
        if isinstance(prefix, str) and prefix:
            return Result.Ok(_FakeConfig(prefix))
        return Result.Error("prefix is missing or empty")

    def validate_input(
        self, config: _FakeConfig, dto_list: list[DataDto]
    ) -> Result[list[DataDto], Any]:
        self.validate_input_calls.append((config, dto_list))
        return Result.Error("invalid input")

    async def handle(self, config: _FakeConfig, input: list[DataDto]) -> CompletedResult:
        self.handle_calls.append((config, input))
        return CompletedWith.Data(list(input))


class _ConditionalFailListHandler(CustomActionHandler[_FakeConfig, list[DataDto]]):
    """Pass-through validator that fails when a dto carries the ``fail`` marker."""

    def __init__(self) -> None:
        self.handle_calls: list[tuple[_FakeConfig, list[DataDto]]] = []
        self.validate_input_calls: list[tuple[_FakeConfig, list[DataDto]]] = []

    @property
    def action_name(self) -> ActionName:
        return ActionName("conditionalfaillist")

    def validate_config(self, raw_config: dict[str, Any]) -> Result[_FakeConfig, Any]:
        prefix = raw_config.get("prefix")
        if isinstance(prefix, str) and prefix:
            return Result.Ok(_FakeConfig(prefix))
        return Result.Error("prefix is missing or empty")

    def validate_input(
        self, config: _FakeConfig, dto_list: list[DataDto]
    ) -> Result[list[DataDto], Any]:
        self.validate_input_calls.append((config, dto_list))
        if any("fail" in item for item in dto_list):
            return Result.Error("chunk invalid")
        return Result.Ok(dto_list)

    async def handle(self, config: _FakeConfig, input: list[DataDto]) -> CompletedResult:
        self.handle_calls.append((config, input))
        return CompletedWith.Data(list(input))


# ======================================================================
# Shared fixtures
# ======================================================================

@pytest.fixture
def make_action_data():
    """Build an ``ActionData`` record with plausible run/step identifiers."""
    def _make(config: Any, input: Any) -> ActionData[Any, Any]:
        return ActionData(
            RunIdValue("runid01"),
            StepIdValue("stepid01"),
            config,
            input,
            Metadata({}),
        )
    return _make


@pytest.fixture
def decorated_list_dto_handler() -> tuple[ConditionalDecorator[_FakeConfig, list[DataDto]], _RecordingListDtoHandler]:
    """Decorator over a list[DataDto] recording handler."""
    inner = _RecordingListDtoHandler()
    return ConditionalDecorator(inner), inner


@pytest.fixture
def key_set_config() -> ConditionalDecoratorConfig[_FakeConfig]:
    """Decorator config with the process_if key enabled."""
    return ConditionalDecoratorConfig(_FakeConfig("pre"), NonEmptyStr(PROCESS_IF_KEY))


@pytest.fixture
def key_none_config() -> ConditionalDecoratorConfig[_FakeConfig]:
    """Decorator config with the process_if key disabled."""
    return ConditionalDecoratorConfig(_FakeConfig("pre"), None)


# ======================================================================
# split_into_chunks
# ======================================================================

class TestSplitIntoChunks:
    def test_absent_key_is_passthrough(self):
        """Key absent -> dto.get(key, False) -> passthrough (code default)."""
        # Arrange
        process_if_key = NonEmptyStr(PROCESS_IF_KEY)
        input_list: list[DataDto] = [{"v": 1}]
        # Act
        leading, chunks = split_into_chunks(process_if_key, input_list)
        # Assert — absent key defaults to False, so the item is passthrough.
        assert leading == [{"v": 1}]
        assert chunks == []

    def test_truthy_and_falsy_values(self):
        """Truthy values are processed; falsy values are passthrough."""
        # Arrange
        process_if_key = NonEmptyStr(PROCESS_IF_KEY)
        input_list: list[DataDto] = [
            {PROCESS_IF_KEY: True, "v": 1},
            {PROCESS_IF_KEY: 1, "v": 2},
            {PROCESS_IF_KEY: False, "v": 3},
            {PROCESS_IF_KEY: 0, "v": 4},
            {PROCESS_IF_KEY: "", "v": 5},
            {PROCESS_IF_KEY: None, "v": 6},
        ]
        # Act
        leading, chunks = split_into_chunks(process_if_key, input_list)
        # Assert — truthy items chunked; trailing falsy items land in the
        # last chunk's passthrough_after (leading stays empty once a chunk exists).
        assert leading == []
        assert chunks == [Chunk([
            {PROCESS_IF_KEY: True, "v": 1},
            {PROCESS_IF_KEY: 1, "v": 2},
        ], [
            {PROCESS_IF_KEY: False, "v": 3},
            {PROCESS_IF_KEY: 0, "v": 4},
            {PROCESS_IF_KEY: "", "v": 5},
            {PROCESS_IF_KEY: None, "v": 6},
        ])]

    def test_leading_interior_trailing_passthrough_placement(self):
        """Passthrough items land in leading, interior, or trailing slots."""
        # Arrange
        process_if_key = NonEmptyStr(PROCESS_IF_KEY)
        p1 = {PROCESS_IF_KEY: False, "v": "p1"}
        t1 = {PROCESS_IF_KEY: True, "v": "t1"}
        p2 = {PROCESS_IF_KEY: False, "v": "p2"}
        t2 = {PROCESS_IF_KEY: True, "v": "t2"}
        p3 = {PROCESS_IF_KEY: False, "v": "p3"}
        input_list: list[DataDto] = [p1, t1, p2, t2, p3]
        # Act
        leading, chunks = split_into_chunks(process_if_key, input_list)
        # Assert
        assert leading == [p1]
        assert chunks == [Chunk([t1], [p2]), Chunk([t2], [p3])]

    def test_empty_input_returns_no_chunks(self):
        """Empty input -> empty leading and zero chunks."""
        # Arrange
        process_if_key = NonEmptyStr(PROCESS_IF_KEY)
        input_list: list[DataDto] = []
        # Act
        leading, chunks = split_into_chunks(process_if_key, input_list)
        # Assert
        assert leading == []
        assert chunks == []

    def test_custom_process_if_key(self):
        """A custom key selects processed items instead of the default key."""
        # Arrange
        process_if_key = NonEmptyStr("flag")
        input_list: list[DataDto] = [
            {"flag": True, "v": 1},
            {"flag": False, "v": 2},
            {"v": 3},
        ]
        # Act
        leading, chunks = split_into_chunks(process_if_key, input_list)
        # Assert — only the custom key is consulted; trailing passthrough
        # items land in the last chunk's passthrough_after.
        assert leading == []
        assert chunks == [Chunk([{"flag": True, "v": 1}], [
            {"flag": False, "v": 2},
            {"v": 3},
        ])]


# ======================================================================
# merge_chunks
# ======================================================================

class TestMergeChunks:
    def test_restores_original_order(self):
        """Processed items replace chunk data; passthrough items keep order."""
        # Arrange
        p1 = {PROCESS_IF_KEY: False, "v": "p1"}
        t1 = {PROCESS_IF_KEY: True, "v": "t1"}
        p2 = {PROCESS_IF_KEY: False, "v": "p2"}
        t2 = {PROCESS_IF_KEY: True, "v": "t2"}
        p3 = {PROCESS_IF_KEY: False, "v": "p3"}
        leading: list[DataDto] = [p1]
        chunks = [Chunk([t1], [p2]), Chunk([t2], [p3])]
        processed: list[list[DataDto]] = [[{"v": "x1"}], [{"v": "x2"}]]
        # Act
        merged = merge_chunks(leading, processed, chunks)
        # Assert
        assert merged == [p1, *processed[0], p2, *processed[1], p3]

    def test_empty_processed_lists_keep_passthrough(self):
        """Empty processed chunks contribute nothing; passthrough survives."""
        # Arrange
        p1 = {PROCESS_IF_KEY: False, "v": "p1"}
        t1 = {PROCESS_IF_KEY: True, "v": "t1"}
        p2 = {PROCESS_IF_KEY: False, "v": "p2"}
        leading: list[DataDto] = [p1]
        chunks = [Chunk([t1], [p2])]
        processed: list[list[DataDto]] = [[]]
        # Act
        merged = merge_chunks(leading, processed, chunks)
        # Assert
        assert merged == [p1, p2]


# ======================================================================
# ConditionalDecoratorConfig parsing (via the factory config validator)
# ======================================================================

class TestConditionalDecoratorConfigParsing:
    @pytest.fixture
    def factory_input(self, decorated_list_dto_handler):
        decorated, _ = decorated_list_dto_handler
        return decorated.to_action_handler_factory_input()

    def test_process_if_present_parses_non_empty_str(self, factory_input):
        """Valid process_if value becomes a NonEmptyStr on the config."""
        # Act
        result = factory_input.config_validator({"prefix": "pre", PROCESS_IF_KEY: "flag"})
        # Assert
        assert result.is_ok()
        config = result.ok
        assert isinstance(config, ConditionalDecoratorConfig)
        assert config.inner_config == _FakeConfig("pre")
        assert isinstance(config.process_if_key, NonEmptyStr)
        assert config.process_if_key == "flag"

    def test_process_if_absent_is_none(self, factory_input):
        """Absent process_if key yields None (whole-input delegation)."""
        # Act
        result = factory_input.config_validator({"prefix": "pre"})
        # Assert
        assert result.is_ok()
        assert result.ok.process_if_key is None

    @pytest.mark.parametrize("raw_value", ["", "   ", 123, None, True])
    def test_process_if_present_but_invalid_is_none(self, factory_input, raw_value):
        """Invalid process_if value parses to None (whole-input delegation)."""
        # Act
        result = factory_input.config_validator({"prefix": "pre", PROCESS_IF_KEY: raw_value})
        # Assert — NonEmptyStr.parse rejects empty/whitespace/non-str values.
        assert result.is_ok()
        assert result.ok.process_if_key is None

    def test_inner_config_error_propagates(self, factory_input):
        """An inner config error survives the wrapper mapping."""
        # Act
        result = factory_input.config_validator({"prefix": ""})
        # Assert
        assert result.is_error()
        assert result.error == "prefix is missing or empty"


# ======================================================================
# ConditionalDecorator — handle_wrapper with D = list[DataDto]
# ======================================================================

class TestHandleWrapperListDto:
    @pytest.fixture
    def factory_input(self, decorated_list_dto_handler):
        decorated, _ = decorated_list_dto_handler
        return decorated.to_action_handler_factory_input()

    async def test_chunks_and_delegates_per_chunk(
        self, factory_input, decorated_list_dto_handler, key_set_config, make_action_data
    ):
        """Key set: input split into chunks; each chunk delegated separately."""
        # Arrange
        _, inner = decorated_list_dto_handler
        input_list: list[DataDto] = [
            {PROCESS_IF_KEY: True, "v": 1},
            {PROCESS_IF_KEY: False, "v": 2},
            {PROCESS_IF_KEY: True, "v": 3},
        ]
        action_data = make_action_data(key_set_config, input_list)
        # Act
        result = await factory_input.handler(action_data)
        # Assert — two chunks, each delegated with its sublist.
        assert inner.handle_calls == [
            (_FakeConfig("pre"), [{PROCESS_IF_KEY: True, "v": 1}]),
            (_FakeConfig("pre"), [{PROCESS_IF_KEY: True, "v": 3}]),
        ]
        assert result == CompletedWith.Data(input_list)

    async def test_process_if_key_preserved_in_output(
        self, factory_input, decorated_list_dto_handler, key_set_config, make_action_data
    ):
        """The process_if key is not removed; it survives into the output."""
        # Arrange
        _, inner = decorated_list_dto_handler
        input_list: list[DataDto] = [
            {PROCESS_IF_KEY: True, "v": 1},
            {PROCESS_IF_KEY: False, "v": 2},
        ]
        action_data = make_action_data(key_set_config, input_list)
        # Act
        result = await factory_input.handler(action_data)
        # Assert — echo handler keeps the key; merge restores order.
        assert result == CompletedWith.Data(input_list)
        assert all(PROCESS_IF_KEY in item for item in result.data)

    async def test_nodata_chunk_treated_as_empty_list(
        self, factory_input, decorated_list_dto_handler, key_set_config, make_action_data
    ):
        """A NoData chunk contributes nothing; passthrough items survive."""
        # Arrange
        _, inner = decorated_list_dto_handler
        inner.script_results(CompletedWith.NoData(), CompletedWith.Data([{"v": 3}]))
        input_list: list[DataDto] = [
            {PROCESS_IF_KEY: True, "v": 1},
            {PROCESS_IF_KEY: False, "v": 2},
            {PROCESS_IF_KEY: True, "v": 3},
        ]
        action_data = make_action_data(key_set_config, input_list)
        # Act
        result = await factory_input.handler(action_data)
        # Assert — chunk 1 empty, chunk 2 processed, passthrough preserved.
        assert result == CompletedWith.Data([
            {PROCESS_IF_KEY: False, "v": 2},
            {"v": 3},
        ])

    async def test_error_chunk_fails_fast(
        self, factory_input, decorated_list_dto_handler, key_set_config, make_action_data
    ):
        """An Error chunk stops processing; remaining chunks are skipped."""
        # Arrange
        _, inner = decorated_list_dto_handler
        inner.script_results(CompletedWith.Error("boom"), CompletedWith.Data([{"v": 3}]))
        input_list: list[DataDto] = [
            {PROCESS_IF_KEY: True, "v": 1},
            {PROCESS_IF_KEY: False, "v": 2},
            {PROCESS_IF_KEY: True, "v": 3},
        ]
        action_data = make_action_data(key_set_config, input_list)
        # Act
        result = await factory_input.handler(action_data)
        # Assert — fail-fast on the first chunk; second chunk never delegated.
        assert result == CompletedWith.Error("boom")
        assert len(inner.handle_calls) == 1

    async def test_empty_input_returns_nodata(
        self, factory_input, decorated_list_dto_handler, key_set_config, make_action_data
    ):
        """Empty input yields NoData and no delegation."""
        # Arrange
        _, inner = decorated_list_dto_handler
        action_data = make_action_data(key_set_config, [])
        # Act
        result = await factory_input.handler(action_data)
        # Assert
        assert result == CompletedWith.NoData()
        assert inner.handle_calls == []

    async def test_all_passthrough_returns_leading(
        self, factory_input, decorated_list_dto_handler, key_set_config, make_action_data
    ):
        """All-passthrough input returns the leading list as Data."""
        # Arrange
        _, inner = decorated_list_dto_handler
        input_list: list[DataDto] = [
            {"v": 1},
            {PROCESS_IF_KEY: False, "v": 2},
        ]
        action_data = make_action_data(key_set_config, input_list)
        # Act
        result = await factory_input.handler(action_data)
        # Assert — no chunks; leading passthrough returned directly.
        assert result == CompletedWith.Data(input_list)
        assert inner.handle_calls == []


# ======================================================================
# ConditionalDecorator — handle_wrapper with record-D and scalar-D
# ======================================================================

class TestHandleWrapperNonDtoInput:
    @pytest.fixture
    def record_factory_input(self):
        inner = _RecordingRecordHandler()
        return ConditionalDecorator(inner).to_action_handler_factory_input(), inner

    @pytest.fixture
    def scalar_factory_input(self):
        inner = _RecordingScalarHandler()
        return ConditionalDecorator(inner).to_action_handler_factory_input(), inner

    async def test_record_d_whole_input_delegation(
        self, record_factory_input, key_set_config, make_action_data
    ):
        """D = list[Record]: isinstance guard degrades to whole-input delegation."""
        # Arrange — data.input carries the validated D (records), as the pipeline provides.
        factory_input, inner = record_factory_input
        validated_input: list[_Record] = [_Record("a"), _Record("b"), _Record("c")]
        action_data = make_action_data(key_set_config, validated_input)
        # Act
        result = await factory_input.handler(action_data)
        # Assert — inner receives the full validated list, not chunks.
        assert inner.handle_calls == [(_FakeConfig("pre"), validated_input)]
        assert result == CompletedWith.Data(["pre:a", "pre:b", "pre:c"])

    async def test_scalar_d_whole_input_delegation(
        self, scalar_factory_input, key_set_config, make_action_data
    ):
        """Scalar D: isinstance guard degrades to whole-input delegation."""
        # Arrange — data.input carries the validated scalar D, as the pipeline provides.
        factory_input, inner = scalar_factory_input
        validated_input = "a|b"
        action_data = make_action_data(key_set_config, validated_input)
        # Act
        result = await factory_input.handler(action_data)
        # Assert — inner receives the full scalar value, not chunks.
        assert inner.handle_calls == [(_FakeConfig("pre"), validated_input)]
        assert result == CompletedWith.Data("A|B")


# ======================================================================
# ConditionalDecorator — handle_wrapper with process_if_key None
# ======================================================================

class TestHandleWrapperKeyNone:
    @pytest.fixture
    def list_dto_factory_input(self, decorated_list_dto_handler):
        decorated, _ = decorated_list_dto_handler
        return decorated.to_action_handler_factory_input()

    async def test_whole_input_delegation(
        self, list_dto_factory_input, decorated_list_dto_handler, key_none_config, make_action_data
    ):
        """Key None: the whole input is delegated without chunking."""
        # Arrange
        _, inner = decorated_list_dto_handler
        input_list: list[DataDto] = [
            {PROCESS_IF_KEY: True, "v": 1},
            {PROCESS_IF_KEY: False, "v": 2},
        ]
        action_data = make_action_data(key_none_config, input_list)
        # Act
        result = await list_dto_factory_input.handler(action_data)
        # Assert
        assert inner.handle_calls == [(_FakeConfig("pre"), input_list)]
        assert result == CompletedWith.Data(input_list)

    async def test_failing_validator_still_delegates_whole_input(
        self, key_none_config, make_action_data
    ):
        """Key None: handle does not re-validate; the failing validator is ignored."""
        # Arrange
        inner = _FailingListHandler()
        factory_input = ConditionalDecorator(inner).to_action_handler_factory_input()
        input_list: list[DataDto] = [{"v": 1}]
        action_data = make_action_data(key_none_config, input_list)
        # Act
        result = await factory_input.handler(action_data)
        # Assert — whole input delegated despite the validator error.
        assert inner.handle_calls == [(_FakeConfig("pre"), input_list)]
        assert result == CompletedWith.Data(input_list)


# ======================================================================
# ConditionalDecorator — factory wiring
# ======================================================================

class TestFactoryWiring:
    def test_input_validator_delegates_to_inner_validator(
        self, decorated_list_dto_handler, key_set_config
    ):
        """validate_input_wrapper forwards inner_config and the dto list."""
        # Arrange
        decorated, inner = decorated_list_dto_handler
        factory_input = decorated.to_action_handler_factory_input()
        dto_list: list[DataDto] = [{"a": 1}]
        # Act
        result = factory_input.input_validator(key_set_config, dto_list)
        # Assert
        assert result.is_ok()
        assert result.ok == dto_list
        assert inner.validate_input_calls == [(_FakeConfig("pre"), dto_list)]

    def test_record_d_input_validator_returns_validated_records(
        self, key_set_config
    ):
        """validate_input_wrapper returns the inner validator's Result as-is."""
        # Arrange
        inner = _RecordingRecordHandler()
        factory_input = ConditionalDecorator(inner).to_action_handler_factory_input()
        dto_list: list[DataDto] = [{"value": "a"}]
        # Act
        result = factory_input.input_validator(key_set_config, dto_list)
        # Assert — current behavior: the inner Result passes through unchanged.
        assert result.is_ok()
        assert result.ok == [_Record("a")]

    def test_handler_name_reflects_inner_handler(self, decorated_list_dto_handler):
        """handle_wrapper.__name__ encodes the inner handler name."""
        # Arrange
        decorated, _ = decorated_list_dto_handler
        factory_input = decorated.to_action_handler_factory_input()
        # Act
        name = factory_input.handler.__name__
        # Assert
        assert name == "ConditionalDecorator(handle_recordinglistdto)"

    async def test_double_decoration_composes(
        self, make_action_data
    ):
        """Double decoration: outer key None delegates to the inner decorator."""
        # Arrange — the outer config's inner_config is the inner decorator's config.
        inner_config = ConditionalDecoratorConfig(_FakeConfig("pre"), NonEmptyStr(PROCESS_IF_KEY))
        outer_config = ConditionalDecoratorConfig(inner_config, None)
        inner = _RecordingListDtoHandler()
        outer = ConditionalDecorator(ConditionalDecorator(inner))
        factory_input = outer.to_action_handler_factory_input()
        input_list: list[DataDto] = [
            {PROCESS_IF_KEY: True, "v": 1},
            {PROCESS_IF_KEY: False, "v": 2},
            {PROCESS_IF_KEY: True, "v": 3},
        ]
        action_data = make_action_data(outer_config, input_list)
        # Act — outer key None delegates the whole input to the inner decorator,
        # which chunks it with the same key.
        result = await factory_input.handler(action_data)
        # Assert
        assert inner.handle_calls == [
            (_FakeConfig("pre"), [{PROCESS_IF_KEY: True, "v": 1}]),
            (_FakeConfig("pre"), [{PROCESS_IF_KEY: True, "v": 3}]),
        ]
        assert result == CompletedWith.Data(input_list)

    def test_double_decoration_name(self):
        """Double decoration nests the handler name."""
        # Arrange
        inner = _RecordingListDtoHandler()
        outer = ConditionalDecorator(ConditionalDecorator(inner))
        # Act
        name = outer.to_action_handler_factory_input().handler.__name__
        # Assert
        assert name == "ConditionalDecorator(ConditionalDecorator(handle_recordinglistdto))"