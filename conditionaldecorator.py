from dataclasses import dataclass
from typing import Any, override


from shared.completedresult import CompletedWith
from shared.pipeline.actionhandler import ActionData, DataDto
from shared.utils.parse import NonEmptyStr

from customactionhandler import ActionHandlerFactoryInput, RegistrableCustomActionHandler

# Module-level constant for passthrough semantics.
# Hardcoded — not configurable. The decorator checks this key in every DataDto.
# Semantics:
#   - bool(dto.get(PROCESS_IF_KEY, True)) == True  -> item is processed
#   - bool(dto.get(PROCESS_IF_KEY, True)) == False -> item is passthrough
#   - key is absent                                 -> treated as True (processed)
PROCESS_IF_KEY: str = "process_if"

# ======================================================================
# ConditionalDecorator — chunk-based conditional processing
# ======================================================================

@dataclass(frozen=True)
class Chunk[D: list[dict]]:
    """
    A chunk of processable items with the passthrough items
    that follow it in the original input order.

    Invariants:
      - data is non-empty (len(data) >= 1)
      - passthrough_after may be empty (for the last chunk)
    """
    data: D
    passthrough_after: D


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


def merge_chunks[D: list[dict]](
    leading_passthrough: D,
    processed_chunks: list[D],
    chunks: list[Chunk[D]]
) -> D:
    """
    Merge processed chunks with passthrough items, restoring the
    original order.

    Algorithm (O(N)):
      - Start with leading_passthrough.
      - For each (chunk, processed) pair:
          * Extend result with processed items.
          * Extend result with chunk.passthrough_after.
    """
    result: D = [] # type: ignore
    result.extend(leading_passthrough)
    for chunk, processed in zip(chunks, processed_chunks):
        result.extend(processed)
        result.extend(chunk.passthrough_after)
    return result

@dataclass(frozen=True)
class ConditionalDecoratorConfig[TCfg]:
    inner_config: TCfg
    process_if_key: NonEmptyStr | None

class ConditionalDecorator[TCfg, D](RegistrableCustomActionHandler[ConditionalDecoratorConfig[TCfg], D]):
    """
    Decorator that adds conditional semantics to any RegistrableCustomActionHandler.

    For each DataDto in the input list, the decorator checks the value of
    the hardcoded key PASSTHROUGH_KEY ("process_if"):
      - If bool(dto.get(PASSTHROUGH_KEY, True)) is True:
          the item is passed to the inner handler for processing.
      - If bool(...) is False:
          the item is passed through unchanged.
      - If the key is absent:
          treated as True (item is processed).

    The input is split into chunks of processable items separated by
    passthrough items. Each chunk is processed independently by the
    inner handler. Results are merged back with passthrough items
    inserted between chunks.

    Key behaviors:
      - No explicit validation is added; all validation is delegated
        to the inner handler via create_handler.
      - The inner handler may change the number of items in a chunk
        (no length check is performed).
      - If the inner handler returns NoData for a chunk, it is treated
        as an empty list (passthrough items are preserved).
      - If the inner handler returns Error for a chunk, processing
        stops immediately (fail-fast); remaining chunks are not processed.
      - The PASSTHROUGH_KEY is NOT removed from DataDto; it is preserved
        in the output for downstream steps.
      - Double decoration is allowed; each layer performs its own
        split/merge independently.

    Limitations:
      - Works only with handlers where D = list[dict]. This is not
        statically enforced; runtime behavior is undefined for other types.
      - Wrapping batch-optimized handlers (FetchDataHandler, SaveDataHandler)
        loses deduplication between chunks, potentially causing redundant
        storage operations.
    """

    def __init__(self, inner: RegistrableCustomActionHandler[TCfg, D]) -> None:
        self._inner = inner

    @override
    def to_action_handler_factory_input(self) -> ActionHandlerFactoryInput[ConditionalDecoratorConfig[TCfg], D]:
        def validate_config_wrapper(raw_config: dict[str, Any]):
            def get_process_if_key():
                if PROCESS_IF_KEY in raw_config:
                    return NonEmptyStr.parse(raw_config[PROCESS_IF_KEY])
                return None
            inner_config_res = inner_factory_input.config_validator(raw_config)
            process_if_key = get_process_if_key()
            config_res = inner_config_res.map(lambda inner_config: ConditionalDecoratorConfig(inner_config, process_if_key))
            return config_res

        def validate_input_wrapper(config: ConditionalDecoratorConfig[TCfg], dto_list: list[DataDto]):
            return inner_factory_input.input_validator(config.inner_config, dto_list)

        async def handle_wrapper(data: ActionData[ConditionalDecoratorConfig[TCfg], D]):
            inner_action_data = ActionData(data.run_id, data.step_id, data.config.inner_config, data.input, data.metadata)
            inner_input = inner_action_data.input
            if data.config.process_if_key is None:
                return await inner_factory_input.handler(inner_action_data)
            # Works only with handlers where D = list[dict]. This is not
            # statically enforced; runtime behavior is undefined for other types.
            if not isinstance(inner_input, list) or not all(isinstance(item, dict) for item in inner_input):
                return await inner_factory_input.handler(inner_action_data)
            leading_passthrough, chunks = split_into_chunks(data.config.process_if_key, inner_input)

            # Edge case: no chunks (all passthrough or empty input)
            if not chunks:
                if leading_passthrough:
                    return CompletedWith.Data(leading_passthrough)
                return CompletedWith.NoData()

            processed_chunks: list[list[dict]] = []
    
            for chunk in chunks:
                chunk_action_data = ActionData[TCfg, D](
                    run_id=data.run_id,
                    step_id=data.step_id,
                    config=inner_action_data.config,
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

            merged = merge_chunks(leading_passthrough, processed_chunks, chunks)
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
