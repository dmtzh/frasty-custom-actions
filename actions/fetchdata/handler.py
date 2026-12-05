import asyncio
from dataclasses import dataclass
import functools
from collections.abc import Callable, Coroutine
from typing import Any

from expression import Option, Result

from shared.action import ActionName
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import Error
from shared.infrastructure.storage.repository import NotFoundError
from shared.pipeline.actionhandler import DataDto
from shared.utils.asyncresult import AsyncResult, coroutine_result
from shared.utils.parse import NonEmptyStr, parse_dict_field
from shared.utils.result import sequence_accumulating, traverse_accumulating_with_index
from shared.validation import format_value_errors, ValueError as ValueErr, ValueInvalid, ValueMissing, with_prefix
from customactionhandler import CustomActionHandler

from .config import FetchDataConfig

# Type alias for a storage client function.
# A storage client is an async function that takes a string ID and returns
# the associated data, or None if the ID is not found.
# It should return Result to handle unexpected error cases without exceptions.
# The function is expected to be a closure that captures its own state
# (e.g., semaphore for concurrency limiting, connection config, cache).
type StorageClient = Callable[[str], Coroutine[Any, Any, Result[Any | None, Any]]]

# Type alias for the function that resolves a storage client by name.
# It takes a non empty string of storage client name and returns
# the associated client, or None if the client is not found.
# It should return Result to handle unexpected error cases without exceptions.
# This is the only dependency FetchDataHandler needs from the storage layer.
type GetClientFunc = Callable[[NonEmptyStr], Result[StorageClient | None, Any]]

@dataclass(frozen=True)
class FetchDataInput:
    id_value: NonEmptyStr
    data: DataDto


class FetchDataHandler(CustomActionHandler[FetchDataConfig, list[FetchDataInput]]):
    """
    Handler that enriches each DataDto with data fetched from an external
    storage by a string ID.

    The storage is resolved via a get_client function injected through the
    constructor. This function takes a storage name (NonEmptyStr) and returns
    Result[StorageClient, Any]. This design follows the Interface
    Segregation Principle: the handler depends only on the specific operation
    it needs, not on a whole registry object.

    Key behaviors:
      - Deduplicates IDs before fetching (only unique IDs are requested).
      - Fetches in parallel via asyncio.gather; the StorageClient itself
        is responsible for limiting concurrency (via its internal semaphore).
      - Enriches DataDto immutably (original dicts are not mutated).
      - If an ID is not found in the storage:
          * If default_value is set -> output_field_name is added with that value.
          * If default_value is not set -> output_field_name is NOT added.
          * If fail_on_missing is True -> step completes with Error.
      - If the storage client raises an exception, the step completes with
        CompletedWith.Error including context (storage_name, id, original message).
    """

    def __init__(self, get_client: GetClientFunc) -> None:
        def _get_client(name: NonEmptyStr):
            opt_client_res = get_client(name).map(Option.of_optional)
            client_res = opt_client_res.bind(lambda opt_client: Result.of_option(opt_client, NotFoundError(str(name))))
            return client_res
        self._get_client = _get_client

    @property
    def action_name(self) -> ActionName:
        return ActionName("fetchdata")

    def validate_config(self, raw_config: dict[str, Any]) -> Result[FetchDataConfig, Any]:
        return FetchDataConfig.from_dict(raw_config).map_error(format_value_errors)

    def validate_input(
        self, config: FetchDataConfig, dto_list: list[DataDto]
    ) -> Result[list[FetchDataInput], Any]:
        """
        Fail-Fast validation: every DataDto must contain the id_field_name key,
        and its value must be a non empty string (since StorageClient accepts str).
        Per-item errors are located with the element index via with_prefix.
        """
        def validate_id_value(dto: DataDto, id_field_name: NonEmptyStr) -> Result[NonEmptyStr, ValueErr]:
            return parse_dict_field(dto, id_field_name, NonEmptyStr.parse)

        def prefixed_validator(idx: int, dto: DataDto):
            return validate_id_value(dto, config.id_field_name)\
                .map(lambda id_val: FetchDataInput(id_val, dto))\
                .map_error(lambda err: tuple([err]))\
                .map_error(functools.partial(with_prefix, f"input_data[{idx}]"))

        return traverse_accumulating_with_index(dto_list, prefixed_validator)\
            .map_error(format_value_errors)

    async def handle(
        self, config: FetchDataConfig, input_list: list[FetchDataInput]
    ) -> CompletedResult:
        @coroutine_result[Error]()
        async def enrich_with_data_workflow():
            # --- Step 1: Resolve the storage client via get_client function ---
            client = await AsyncResult.from_result(self._get_client(config.storage_name))\
                .map_error(lambda err: Error(f"'Get storage client error: {err}"))
            # --- Step 2: Deduplicate IDs, preserving first-occurrence order ---
            unique_ids: tuple[NonEmptyStr, ...] = tuple(
                dict.fromkeys(item.id_value for item in input_list)
            )
            # --- Step 3: Parallel fetch with context-aware error handling ---
            async def fetch_item(storage_client: StorageClient, id_value: NonEmptyStr):
                opt_item_res = await storage_client(id_value)
                opt_item_with_id_res = opt_item_res.map(lambda opt_item: (id_value, opt_item) if opt_item is not None else None)
                return opt_item_with_id_res
            tasks = [fetch_item(client, id_value) for id_value in unique_ids]
            results_res = await asyncio.gather(*tasks)
            fetched_items = await AsyncResult.from_result(sequence_accumulating(results_res)).map(lambda opt_items: {item[0]: item[1] for item in opt_items if item is not None})
            # --- Step 4:  Enforce fail_on_missing if configured ---
            if config.fail_on_missing:
                missing_ids = [id_value for id_value in unique_ids if id_value not in fetched_items]
                if missing_ids:
                    err = Error(f"Missing data in storage '{config.storage_name}' for IDs: {missing_ids}")
                    await AsyncResult.from_result(Result.Error(err))
            # --- Step 5: Enrich each DataDto immutably ---
            enriched_list: list[DataDto] = []
            for item in input_list:
                id_value = item.id_value
                dto = item.data
                use_fetched_value = id_value in fetched_items
                if use_fetched_value:
                    output_value = fetched_items[id_value]
                    enriched_list.append(
                        dto | {config.output_field_name: output_value}
                    )
                elif config.default_value is not None:
                    enriched_list.append(
                        dto | {config.output_field_name: config.default_value.value}
                    )
                else:
                    # default_value is not set (sentinel) -> preserve original structure
                    enriched_list.append(dto)
            return enriched_list
        def ok_to_completed_result(result_list: list[DataDto]) -> CompletedResult:
            return CompletedWith.Data(result_list) if result_list or config.return_empty_result else CompletedWith.NoData()
        def err_to_completed_result(err: Error) -> CompletedResult:
            return CompletedWith.Error(str(err))

        enriched_data_res = await enrich_with_data_workflow()
        return enriched_data_res.map(ok_to_completed_result).default_with(err_to_completed_result)
