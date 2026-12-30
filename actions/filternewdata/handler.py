from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from typing import Any


from expression import Result
from shared.action import ActionName
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import Error, ValueProcessingError, format_value_processing_errors
from shared.infrastructure.storage.repository import StorageError
from shared.pipeline.actionhandler import DataDto
from shared.utils.asyncresult import async_result, coroutine_result
from shared.utils.exceptiondecorators import async_ex_to_error_result
from shared.utils.result import traverse_accumulating_with_index
from shared.validation import format_value_errors

from customactionhandler import CustomActionHandler

from .config import CompareTo, FilterNewDataConfig
from .previousdatastore import PreviousDataStore
from .projection import CompiledProjectionResolver, IdentityProjectionResolver

@dataclass(frozen=True)
class ProjectedDataDto:
    dto: DataDto
    projection: DataDto

type FilterNewDataInput = list[ProjectedDataDto]

class FilterNewDataHandler(CustomActionHandler[FilterNewDataConfig, FilterNewDataInput]):
    """
    Handler that filters out items already present in the previous data storage.
    
    Key behaviors:
      - Supports four comparison modes:
          * ALL: Accumulates all unique items seen so far
          * LAST: Compares with the last batch only
          * ALL_READONLY: Filters against accumulated history without updating
          * LAST_READONLY: Filters against last batch without updating
      - Uses PreviousDataStore for persistent storage across pipeline runs
      - Strategies are created once in __init__ as closures capturing the storage
    """

    def __init__(self, previous_data_storage: PreviousDataStore) -> None:
        self._get_strategy = _create_strategies(previous_data_storage)

    @property
    def action_name(self) -> ActionName:
        return ActionName("filternewdata")
    
    def validate_config(self, raw_config: dict[str, Any]) -> Result[FilterNewDataConfig, Any]:
        return FilterNewDataConfig.from_dict(raw_config).map_error(format_value_errors)
    
    def validate_input(self, config: FilterNewDataConfig, dto_list: list[DataDto]) -> Result[FilterNewDataInput, Any]:
        # convert input to projected input
        def dto_to_projected_dto(idx: int, dto: DataDto):
            match config.resolver:
                case IdentityProjectionResolver():
                    # Identity apply never fails — no error channel.
                    return Result.Ok(ProjectedDataDto(dto, config.resolver.apply(dto)))
                case CompiledProjectionResolver():
                    return config.resolver.apply(dto)\
                        .map(lambda projection: ProjectedDataDto(dto, projection))\
                        .map_error(lambda err: ValueProcessingError(name=f"input_data[{idx}]", value=dto, operation=f"apply projection {err.expression}", cause=err))

        projected_input_res = traverse_accumulating_with_index(dto_list, dto_to_projected_dto)
        return projected_input_res\
            .map_error(format_value_processing_errors)
    
    async def handle(self, config: FilterNewDataConfig, input: FilterNewDataInput) -> CompletedResult:
        @coroutine_result[Error]()
        async def filter_new_data_workflow():
            # Get the strategy function for the configured comparison mode
            strategy_func = self._get_strategy(config.compare_to)

            # Execute the strategy
            new_data = await async_result(strategy_func)(config.set_name, input)
            return new_data
            
        def ok_to_completed_result(result_data: list[DataDto]):
            return CompletedWith.Data(result_data) if result_data else CompletedWith.NoData()
        def err_to_completed_result(err: Error):
            return CompletedWith.Error(str(err))

        new_data_res = await filter_new_data_workflow()
        completed_result = new_data_res.map(ok_to_completed_result).default_with(err_to_completed_result)
        return completed_result

# --- Module-level compare to strategy functions ---
type CompareToStrategyFunc = Callable[[str, FilterNewDataInput], Coroutine[Any, Any, Result[list[DataDto], StorageError]]]

def _create_strategies(previous_data_storage: PreviousDataStore):
    """
    Create strategy functions as closures capturing the storage instance.
    This allows using the @with_storage decorator while maintaining DI.
    """

    @async_ex_to_error_result(StorageError.from_exception)
    @previous_data_storage.with_storage
    def apply_append_to_all(items: dict[str, list[DataDto]] | None, input: FilterNewDataInput) -> tuple[list[DataDto], dict[str, list[DataDto]]]:
        """
        Accumulates all unique items seen so far for the given set_name.
        Returns new unique items and the updated state.
        """
        match items:
            case None:
                return ([item.dto for item in input], {CompareTo.ALL.value: [item.projection for item in input]})
            case _:
                if CompareTo.ALL.value not in items:
                    return ([item.dto for item in input], items | {CompareTo.ALL.value: [item.projection for item in input]})
                history = items[CompareTo.ALL.value]
                new_items = [item for item in input if item.projection not in history]
                updated_history = history + [item.projection for item in new_items]
                return ([item.dto for item in new_items], items | {CompareTo.ALL.value: updated_history})

    @async_ex_to_error_result(StorageError.from_exception)
    @previous_data_storage.with_storage
    def apply_replace_last(items: dict[str, list[DataDto]] | None, input: FilterNewDataInput) -> tuple[list[DataDto], dict[str, list[DataDto]]]:
        """
        Compares input with the last batch of items seen for the given set_name.
        Updates the state to reflect the current input as the last batch.
        """
        match items:
            case None:
                return ([item.dto for item in input], {CompareTo.LAST.value: [item.projection for item in input]})
            case _:
                if CompareTo.LAST.value not in items:
                    return ([item.dto for item in input], items | {CompareTo.LAST.value: [item.projection for item in input]})
                last_batch = items[CompareTo.LAST.value]
                new_items = [item.dto for item in input if item.projection not in last_batch]
                updated_history = [item.projection for item in input]
                return (new_items, items | {CompareTo.LAST.value: updated_history})

    @async_ex_to_error_result(StorageError.from_exception)
    async def apply_readonly_filter_all(set_name: str, input: FilterNewDataInput) -> list[DataDto]:
        """
        Filters out items already present in the accumulated history (ALL mode) without updating state.
        """
        items = await previous_data_storage.get(set_name)
        match items:
            case None:
                return [item.dto for item in input]
            case _:
                history = items.get(CompareTo.ALL.value, [])
                match history:
                    case []:
                        return [item.dto for item in input]
                    case _:
                        return [item.dto for item in input if item.projection not in history]

    @async_ex_to_error_result(StorageError.from_exception)
    async def apply_readonly_filter_last(set_name: str, input: FilterNewDataInput) -> list[DataDto]:
        """
        Filters out items present in the last batch (LAST mode) without updating state.
        """
        items = await previous_data_storage.get(set_name)
        match items:
            case None:
                return [item.dto for item in input]
            case _:
                history = items.get(CompareTo.LAST.value, [])
                match history:
                    case []:
                        return [item.dto for item in input]
                    case _:
                        return [item.dto for item in input if item.projection not in history]

    def get_strategy(compare_to: CompareTo) -> CompareToStrategyFunc:
        match compare_to:
            case CompareTo.ALL:
                return apply_append_to_all
            case CompareTo.LAST:
                return apply_replace_last
            case CompareTo.ALL_READONLY:
                return apply_readonly_filter_all
            case CompareTo.LAST_READONLY:
                return apply_readonly_filter_last
    return get_strategy