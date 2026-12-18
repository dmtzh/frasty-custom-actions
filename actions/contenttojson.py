from dataclasses import dataclass
import functools
import json
from typing import Any

from expression import Result

from shared.action import ActionName
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import Error
from shared.pipeline.actionhandler import DataDto
from shared.utils.asyncresult import AsyncResult, coroutine_result
from shared.utils.exceptiondecorators import ex_to_error_result
from shared.utils.parse import parse_bool_str, parse_dict_field
from shared.utils.result import apply, traverse_accumulating_with_index
from shared.validation import ValueError as ValueErr, ValueInvalid, format_value_errors, with_prefix

from customactionhandler import CustomActionHandler

from .getfromjson.config import GetFromJsonConfig, GetFromJsonOperationConfig
from .getfromjson.handler import GetFromJsonHandler

@dataclass(frozen=True)
class ContentToJsonConfig:
    operations: tuple[GetFromJsonOperationConfig, ...] | None
    return_empty_result: bool

    @staticmethod
    def from_dict(data: dict[str, Any]) -> Result['ContentToJsonConfig', tuple[ValueErr, ...]]:
        def validate_operations() -> Result[tuple[GetFromJsonOperationConfig, ...] | None, tuple[ValueErr, ...]]:
            if "operations" not in data:
                return Result.Ok(None)
            def validate_raw_operation(idx: int, raw_operation: Any) -> Result[GetFromJsonOperationConfig, tuple[ValueErr, ...]]:
                match raw_operation:
                    case dict():
                        return GetFromJsonOperationConfig.from_dict(raw_operation) \
                            .map_error(functools.partial(with_prefix, f"operations[{idx}]"))
                    case _:
                        return Result.Error((ValueInvalid(f"operations[{idx}]", raw_operation),))
            raw_operations_res = parse_dict_field(
                data, "operations",
                lambda ops: ops if isinstance(ops, list) and ops else None,
            ).map_error(lambda err: tuple([err]))
            return raw_operations_res.bind(
                lambda raw_ops: traverse_accumulating_with_index(raw_ops, validate_raw_operation).map(tuple)
            )
        def validate_return_empty_result() -> Result[bool, ValueErr]:
            if "return_empty_result" not in data:
                return Result.Ok(False)
            return parse_dict_field(data, "return_empty_result", parse_bool_str)
        operations_res = validate_operations()
        return_empty_result_res = validate_return_empty_result()
        config_res = apply(ContentToJsonConfig, lambda errs: errs, operations_res, return_empty_result_res)
        return config_res

@dataclass(frozen=True)
class ContentToJsonInput:
    # Plain str, not NonEmptyStr: validation intentionally accepts the empty string
    # (P2 quirk, pinned by characterization tests); "" fails later as a JSON parse
    # processing error instead (TYP-1: refinement would add ceremony without benefit).
    content: str
    data: DataDto

class ContentToJsonHandler(CustomActionHandler[ContentToJsonConfig, list[ContentToJsonInput]]):
    @property
    def action_name(self) -> ActionName:
        return ActionName("contenttojson")
    
    def validate_config(self, raw_config: dict[str, Any]) -> Result[ContentToJsonConfig, Any]:
        return ContentToJsonConfig.from_dict(raw_config).map_error(format_value_errors)
    
    def validate_input(self, _: ContentToJsonConfig, dto_list: list[DataDto]) -> Result[list[ContentToJsonInput], Any]:
        if not dto_list:
            return Result.Error("input data is missing")

        def validate_item(idx: int, dto: DataDto) -> Result[ContentToJsonInput, ValueErr]:
            return parse_dict_field(dto, "content", lambda v: v if isinstance(v, str) else None) \
                .map(lambda content: ContentToJsonInput(content, dto)) \
                .map_error(lambda err: err.with_prefix(f"input_data[{idx}]"))

        return traverse_accumulating_with_index(dto_list, validate_item) \
            .map_error(format_value_errors)
    
    async def handle(self, config: ContentToJsonConfig, input_list: list[ContentToJsonInput]) -> CompletedResult:
        """Parse each item's 'content' string into JSON, then optionally apply getfromjson operations.

        Atomic (DES-2/ACC-1, normalizetext pattern): any item whose content fails json.loads
        fails the whole handle with accumulated input_data[{idx}]-localized plain Error
        messages (joined as str of the Error tuple, the codebase convention); failed items
        are never silently discarded. The former partial-failure silent-discard quirk (P3)
        was resolved by product decision in favor of atomic failure.

        DES-2 record: validate_input wraps each validated item into ContentToJsonInput(content,
        data) so the declared input type matches what handle consumes; handle reads .content /
        .data instead of re-reading raw dicts (PAT-2). The content field is plain str, not
        NonEmptyStr: the empty string passes validation (P2 quirk, pinned) and fails later
        here as a JSON parse processing error (TYP-1). Processing errors stay plain Error —
        never laundered through ValueInvalid/ValueErr — with the element index baked into the
        message; the safe wrapper is built once outside the per-item callback.
        """
        def content_to_json(input: ContentToJsonInput) -> DataDto:
            json_content = json.loads(input.content)
            dict_without_content = {k: v for k, v in input.data.items() if k != "content"}
            return dict_without_content | {"content": json_content}

        # Wrapper built once (DES-2): json.loads exceptions become plain Error, not validation errors.
        content_to_json_safe = ex_to_error_result(Error.from_exception)(content_to_json)

        # Per-item errors are located with the element index (normalizetext pattern).
        def prefixed_content_to_json(idx: int, input: ContentToJsonInput) -> Result[DataDto, Error]:
            return content_to_json_safe(input) \
                .map_error(lambda err: Error(f"input_data[{idx}].content: {err.message}"))

        @coroutine_result[tuple[Error, ...]]()
        async def content_to_json_workflow():
            input_list_with_json_content = await AsyncResult.from_result(traverse_accumulating_with_index(input_list, prefixed_content_to_json))
            match config.operations:
                case None:
                    return CompletedWith.Data(input_list_with_json_content)
                case ops:
                    get_from_json_config = GetFromJsonConfig(ops, config.return_empty_result)
                    return await GetFromJsonHandler().handle(get_from_json_config, input_list_with_json_content)

        def err_to_completed_result(errs: tuple[Error, ...]) -> CompletedResult:
            return CompletedWith.Error(str(errs))

        content_to_json_res = await content_to_json_workflow()
        return content_to_json_res.default_with(err_to_completed_result)
