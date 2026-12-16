from dataclasses import dataclass
import functools
import json
from typing import Any

from expression import Result

from shared.action import ActionName
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import Error
from shared.pipeline.actionhandler import DataDto
from shared.utils.exceptiondecorators import ex_to_error_result
from shared.utils.parse import parse_bool_str, parse_dict_field
from shared.utils.result import apply, sequence_accumulating, to_ok_list, traverse_accumulating_with_index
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
            ).map_error(lambda err: (err,))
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

type ContentToJsonInput = list[DataDto]

class ContentToJsonHandler(CustomActionHandler[ContentToJsonConfig, ContentToJsonInput]):
    @property
    def action_name(self) -> ActionName:
        return ActionName("contenttojson")
    
    def validate_config(self, raw_config: dict[str, Any]) -> Result[ContentToJsonConfig, Any]:
        return ContentToJsonConfig.from_dict(raw_config).map_error(format_value_errors)
    
    def validate_input(self, _: ContentToJsonConfig, dto_list: list[DataDto]) -> Result[ContentToJsonInput, Any]:
        if not dto_list:
            return Result.Error("input data is missing")

        def validate_item(idx: int, dto: DataDto) -> Result[DataDto, ValueErr]:
            return parse_dict_field(dto, "content", lambda v: v if isinstance(v, str) else None) \
                .map(lambda _: dto) \
                .map_error(lambda err: err.with_prefix(f"input_data[{idx}]"))

        return traverse_accumulating_with_index(dto_list, validate_item) \
            .map_error(format_value_errors)
    
    async def handle(self, config: ContentToJsonConfig, input_list: ContentToJsonInput) -> CompletedResult:
        """Parse each dto's 'content' string into JSON, then optionally apply getfromjson operations.

        Pinned as-is quirks (covered by characterization tests — do not change without a
        product decision; see refactor plan Risks R1/R2):
        - P3: partial failure silently discards items whose content fails json.loads when
          at least one item succeeds; getfromjson then runs on the partial list.
        - P4: the all-fail error message is the codebase-convention str(Error) dataclass
          repr, comma-joined, without input_data[{idx}] localization.
        Both diverge from the atomic traverse_accumulating convention (DES-2/ACC-1);
        known TODO: revisit if the product owner endorses atomic failure.

        DES-2 do-not-apply (TYP-1): a dedicated ContentToJsonInput(content, data) record is
        intentionally not introduced — validate_input already validates 'content', and
        pairing payload with validated value adds ceremony without benefit; introducing it
        would force an error-channel reshaping that breaks the pinned characterization
        tests (DEC-1: document the choice).
        """
        @ex_to_error_result(Error.from_exception)
        def content_to_json(dto: DataDto) -> DataDto:
            json_content = json.loads(dto["content"])
            dict_without_content = {k: v for k, v in dto.items() if k != "content"}
            return dict_without_content | {"content": json_content}

        results = [content_to_json(dto) for dto in input_list]
        # Preserve as-is semantics (P3/P4): successes only; all-fail -> joined str(Error) messages.
        success_results = to_ok_list(*results)
        match success_results:
            case []:
                errs = sequence_accumulating(results).swap().default_value(tuple[Error, ...]())
                return CompletedWith.Error(", ".join(str(err) for err in errs))
            case _:
                match config.operations:
                    case None:
                        return CompletedWith.Data(success_results)
                    case _:
                        get_from_json_config = GetFromJsonConfig(config.operations, config.return_empty_result)
                        return await GetFromJsonHandler().handle(get_from_json_config, success_results)