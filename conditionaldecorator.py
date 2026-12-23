from collections.abc import Generator
from dataclasses import dataclass
from typing import Any, override

from expression import Result, effect

from shared.completedresult import CompletedResult, CompletedWith
from shared.pipeline.actionhandler import ActionData, DataDto
from shared.utils.asyncresult import coroutine_result
from shared.utils.parse import NonEmptyStr

from customactionhandler import ActionHandlerFactoryInput, RegistrableCustomActionHandler

# Module-level constant for passthrough semantics.
# Hardcoded — not configurable. The decorator checks this key in every DataDto.
# Semantics:
#   - bool(dto.get(PROCESS_IF_KEY, False)) == True  -> item is processed
#   - bool(dto.get(PROCESS_IF_KEY, False)) == False -> item is passthrough
#   - key is absent                                 -> treated as False (passthrough)
PROCESS_IF_KEY: str = "process_if"

# ======================================================================
# ConditionalDecorator — chunk-based conditional processing
# ======================================================================

@dataclass(frozen=True)
class Chunk[D]:
    """
    A chunk of processable items with the passthrough items
    that follow it in the original input order.

    ``D`` is the chunk's data type: raw ``list[DataDto]`` items when produced
    by ``split_into_chunks``; the inner handler's validated type ``D`` when
    produced at the validation boundary.

    Invariants:
      - data is non-empty (len(data) >= 1)
      - passthrough_after may be empty (for the last chunk)
    """
    data: D
    passthrough_after: list[DataDto]


@dataclass(frozen=True)
class ConditionalDecoratorInput[D]:
    """
    Validated decorator input record (DES-2): binds what ``handle`` consumes.

    Built by ``validate_input_wrapper``: the inner input validator runs on the
    whole list first (index-localized errors over all dtos, including
    passthrough items), then per chunk, converting each chunk from
    ``list[DataDto]`` to the inner ``D``.

    Exactly one of the two shapes is populated:
      - key None: ``whole_input`` is the validated whole-list input;
        ``leading_passthrough`` and ``chunks`` are empty.
      - key set: ``whole_input`` is None; ``leading_passthrough`` holds the
        leading passthrough items and ``chunks`` holds the validated chunks
        (each chunk's validated inner ``D`` plus its ``passthrough_after``).
    """
    whole_input: D | None
    leading_passthrough: list[DataDto]
    chunks: list[Chunk[D]]


def split_into_chunks[D: list[dict]](
    process_if_key: NonEmptyStr,
    input_list: D
) -> tuple[D, list[Chunk[D]]]:
    """
    Split input list into leading passthrough items and chunks of
    processable items.

    Algorithm (single pass, O(N)):
      - Walk through input_list left to right.
      - Accumulate processable items into current_data.
      - When a passthrough item is encountered:
          * If current_data is non-empty: finalize the current chunk
            with this passthrough as the first element of passthrough_after.
          * If current_data is empty: append to passthrough_after of
            the last chunk, or to leading_passthrough if no chunks yet.
      - At the end: if current_data is non-empty, finalize the last chunk
        with empty passthrough_after.

    Returns:
        (leading_passthrough, chunks)
    """
    leading_passthrough: D = [] # type: ignore
    chunks_data: list[D] = []
    chunks_passthrough_after: list[D] = []
    current_data: D | None = None

    for dto in input_list:
        is_process = bool(dto.get(process_if_key, False))

        if is_process:
            if current_data is None:
                current_data = [dto] # type: ignore
            else:
                current_data.append(dto)
        else:
            if current_data is not None:
                chunks_data.append(current_data)
                chunks_passthrough_after.append([dto]) # type: ignore
                current_data = None
            else:
                if chunks_passthrough_after:
                    chunks_passthrough_after[-1].append(dto)
                else:
                    leading_passthrough.append(dto)

    if current_data is not None:
        chunks_data.append(current_data)
        chunks_passthrough_after.append([]) # type: ignore

    chunks = [
        Chunk(data, passthrough)
        for data, passthrough in zip(chunks_data, chunks_passthrough_after)
    ]

    return leading_passthrough, chunks


def merge_chunks[D](
    leading_passthrough: list[DataDto],
    processed_chunks: list[D],
    chunks: list[Chunk[D]]
) -> list:
    """
    Merge processed chunks with passthrough items, restoring the
    original order.

    Algorithm (O(N)):
      - Start with leading_passthrough.
      - For each (chunk, processed) pair:
          * Extend result with processed items.
          * Extend result with chunk.passthrough_after.
    """
    result: list = []
    result.extend(leading_passthrough)
    for chunk, processed in zip(chunks, processed_chunks):
        result.extend(processed) # type: ignore
        result.extend(chunk.passthrough_after)
    return result

@dataclass(frozen=True)
class ConditionalDecoratorConfig[TCfg]:
    inner_config: TCfg
    process_if_key: NonEmptyStr | None

class ConditionalDecorator[TCfg, D](RegistrableCustomActionHandler[ConditionalDecoratorConfig[TCfg], ConditionalDecoratorInput[D]]):
    """
    Decorator that adds conditional semantics to any RegistrableCustomActionHandler.

    The decorator declares ``ConditionalDecoratorInput[D]`` as its own input type,
    independent of the inner handler's data type ``D`` (mirroring how
    ``ConditionalDecoratorConfig`` wraps ``inner_config``). The record binds what
    ``handle`` consumes: the validated whole-list input (key None) or the leading
    passthrough items plus the validated chunks (each chunk's inner ``D`` plus its
    ``passthrough_after`` items).

    Validation happens at the validation boundary (``validate_input_wrapper``):
    the inner input validator runs on the whole list first (index-localized errors
    over all dtos, including passthrough items), then per chunk, converting each
    chunk from ``list[DataDto]`` to ``D``. ``handle`` consumes the validated values
    and makes no validator calls.

    For each DataDto in the input list, the decorator checks the value of
    the hardcoded key PROCESS_IF_KEY ("process_if"):
      - If bool(dto.get(PROCESS_IF_KEY, False)) is True:
          the item is passed to the inner handler for processing.
      - If bool(...) is False:
          the item is passed through unchanged.
      - If the key is absent:
          treated as False (item is passthrough) — the code default.

    The input is split into chunks of processable items separated by
    passthrough items. Each chunk is validated by the inner input validator
    (list[DataDto] -> D) at the validation boundary and processed independently
    by the inner handler. Results are merged back with passthrough items inserted
    between chunks.

    Key behaviors:
      - The inner input validator runs per chunk at the validation boundary, so
        the inner D type is independent of the decorator's list[DataDto] input.
      - The inner handler may change the number of items in a chunk
        (no length check is performed).
      - If the inner handler returns NoData for a chunk, it is treated
        as an empty list (passthrough items are preserved).
      - If the inner handler returns Error for a chunk, processing
        stops immediately (fail-fast); remaining chunks are not processed.
      - The PROCESS_IF_KEY is NOT removed from DataDto; it is preserved
        in the output for downstream steps.
      - Double decoration is allowed; each layer performs its own
        split/merge independently.

    Limitations:
      - Wrapping batch-optimized handlers (FetchDataHandler, SaveDataHandler)
        loses deduplication between chunks, potentially causing redundant
        storage operations.
    """

    def __init__(self, inner: RegistrableCustomActionHandler[TCfg, D]) -> None:
        self._inner = inner

    @override
    def to_action_handler_factory_input(self) -> ActionHandlerFactoryInput[ConditionalDecoratorConfig[TCfg], ConditionalDecoratorInput[D]]:
        def validate_config_wrapper(raw_config: dict[str, Any]):
            def get_process_if_key():
                if PROCESS_IF_KEY in raw_config:
                    return NonEmptyStr.parse(raw_config[PROCESS_IF_KEY])
                return None
            inner_config_res = inner_factory_input.config_validator(raw_config)
            process_if_key = get_process_if_key()
            config_res = inner_config_res.map(lambda inner_config: ConditionalDecoratorConfig(inner_config, process_if_key))
            return config_res

        def validate_input_wrapper(config: ConditionalDecoratorConfig[TCfg], dto_list: list[DataDto]) -> Result[ConditionalDecoratorInput[D], Any]:
            @effect.result[list[Chunk[D]], Any]()
            def validate_chunks(raw_chunks: list[Chunk[list[DataDto]]]) -> Generator[Any, Any, list[Chunk[D]]]:
                validated_chunks: list[Chunk[D]] = []
                for raw_chunk in raw_chunks:
                    chunk_input = yield from inner_factory_input.input_validator(config.inner_config, raw_chunk.data)
                    validated_chunks.append(Chunk(chunk_input, raw_chunk.passthrough_after))
                return validated_chunks
            
            whole_input_res = inner_factory_input.input_validator(config.inner_config, dto_list)
            if config.process_if_key is None:
                return whole_input_res.map(lambda inner_input: ConditionalDecoratorInput(inner_input, [], []))

            leading_passthrough, raw_chunks = split_into_chunks(config.process_if_key, dto_list)
            return whole_input_res\
                .bind(lambda _: validate_chunks(raw_chunks))\
                .map(lambda validated_chunks: ConditionalDecoratorInput(None, leading_passthrough, validated_chunks))

        async def handle_wrapper(data: ActionData[ConditionalDecoratorConfig[TCfg], ConditionalDecoratorInput[D]]):
            record = data.input
            inner_config = data.config.inner_config
            if record.whole_input is not None:
                whole_input = record.whole_input

                @coroutine_result[Any]()
                async def whole_input_workflow():
                    inner_action_data = ActionData[TCfg, D](
                        run_id=data.run_id,
                        step_id=data.step_id,
                        config=inner_config,
                        input=whole_input,
                        metadata=data.metadata
                    )
                    return await inner_factory_input.handler(inner_action_data)

                def err_to_completed_result(err: Any) -> CompletedResult:
                    return CompletedWith.Error(str(err))

                whole_input_res = await whole_input_workflow()
                return whole_input_res.default_with(err_to_completed_result)

            # Edge case: no chunks (all passthrough or empty input)
            if not record.chunks:
                if record.leading_passthrough:
                    return CompletedWith.Data(record.leading_passthrough)
                return CompletedWith.NoData()

            processed_chunks: list = []

            for chunk in record.chunks:
                chunk_action_data = ActionData[TCfg, D](
                    run_id=data.run_id,
                    step_id=data.step_id,
                    config=inner_config,
                    input=chunk.data,
                    metadata=data.metadata
                )
                chunk_result = await inner_factory_input.handler(chunk_action_data)
                match chunk_result:
                    case CompletedWith.Data(processed_list):
                        processed_chunks.append(processed_list)
                    case CompletedWith.NoData():
                        # Treat NoData as empty list; passthrough items preserved
                        processed_chunks.append([])
                    case CompletedWith.Error(message=message):
                        # Fail-fast: stop processing remaining chunks
                        return CompletedWith.Error(message)

            merged = merge_chunks(record.leading_passthrough, processed_chunks, record.chunks)
            if merged:
                return CompletedWith.Data(merged)
            return CompletedWith.NoData()

        inner_factory_input = self._inner.to_action_handler_factory_input()
        handle_wrapper.__name__ = f"ConditionalDecorator({inner_factory_input.handler.__name__})"
        return ActionHandlerFactoryInput(
            action=inner_factory_input.action,
            config_validator=validate_config_wrapper,
            input_validator=validate_input_wrapper,
            handler=handle_wrapper
        )
