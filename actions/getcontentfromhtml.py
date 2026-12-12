from dataclasses import dataclass
import functools
from typing import Any

from expression import Result
from parsel import Selector

from shared.action import ActionName
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import Error
from shared.pipeline.actionhandler import DataDto
from shared.utils.exceptiondecorators import ex_to_error_result
from shared.utils.parse import DefaultValue, NonEmptyStr, parse_bool_str, parse_dict_field, parse_optional_default_value
from shared.utils.result import apply, traverse_accumulating_with_index
from shared.validation import format_value_errors, ValueError as ValueErr, ValueInvalid, ValueMissing, with_prefix

from customactionhandler import CustomActionHandler

@dataclass(frozen=True)
class GetContentFromHtmlConfigSelector:
    @dataclass(frozen=True)
    class CssSelector:
        css: NonEmptyStr

        def process_content(self, content: str) -> list[str]:
            return Selector(text=content).css(self.css).getall()

    @dataclass(frozen=True)
    class RegexSelector:
        regex: NonEmptyStr

        def process_content(self, content: str) -> list[str]:
            return Selector(text=content).re(self.regex)

    @dataclass(frozen=True)
    class XPathSelector:
        xpath: NonEmptyStr

        def process_content(self, content: str) -> list[str]:
            return Selector(text=content).xpath(self.xpath).getall()

    selector: "CssSelector | RegexSelector | XPathSelector"
    output_name: NonEmptyStr | None
    # DefaultValue values are shared by reference across output dtos when substituted
    # (documented in shared/utils/parse.py) — never cloned.
    default_value: DefaultValue | None

    def process_matches(self, content: str, input: DataDto) -> list[DataDto]:
        matches = self.selector.process_content(content)
        output_name = self.output_name or "content"
        match matches:
            case []:
                return [input | {output_name: self.default_value.value}] if self.default_value is not None else []
            case _:
                return [input | {output_name: match} for match in matches]

    @staticmethod
    def from_dict(data: dict) -> Result['GetContentFromHtmlConfigSelector', tuple[ValueErr, ...]]:
        # Explicit dispatch on the first present query key (H-4). The original
        # or-chain relied on expression Result being always truthy (it defines
        # no __bool__/__len__), so the FIRST present key wins even when its
        # value is invalid (e.g. {"css": "", "regex": "r"} fails on 'css'
        # instead of falling through to 'regex'). Preserved intentionally.
        match data:
            case {"css": _}:
                selector_res: Result[GetContentFromHtmlConfigSelector.CssSelector, ValueErr] = \
                    parse_dict_field(data, "css", NonEmptyStr.parse).map(GetContentFromHtmlConfigSelector.CssSelector)
            case {"regex": _}:
                selector_res = parse_dict_field(data, "regex", NonEmptyStr.parse).map(GetContentFromHtmlConfigSelector.RegexSelector)
            case {"xpath": _}:
                selector_res = parse_dict_field(data, "xpath", NonEmptyStr.parse).map(GetContentFromHtmlConfigSelector.XPathSelector)
            case _:
                selector_res = Result[GetContentFromHtmlConfigSelector.CssSelector, ValueErr].Error(ValueMissing("css/regex/xpath"))
        def validate_output_name() -> Result[NonEmptyStr | None, ValueErr]:
            if "output_name" not in data:
                return Result.Ok(None)
            return parse_dict_field(data, "output_name", NonEmptyStr.parse)
        output_name_res = validate_output_name()
        opt_default_value = parse_optional_default_value(data)
        config_res = apply(lambda selector, output_name: GetContentFromHtmlConfigSelector(selector, output_name, opt_default_value), lambda errs: errs, selector_res, output_name_res)
        return config_res

@dataclass(frozen=True)
class GetContentFromHtmlConfig:
    selectors: tuple[GetContentFromHtmlConfigSelector, ...]
    return_empty_result: bool

    @staticmethod
    def from_dict(data: dict[str, Any]) -> Result['GetContentFromHtmlConfig', tuple[ValueErr, ...]]:
        def validate_raw_selector(idx: int, raw_selector: Any) -> Result[GetContentFromHtmlConfigSelector, tuple[ValueErr, ...]]:
            match raw_selector:
                case dict():
                    return GetContentFromHtmlConfigSelector.from_dict(raw_selector) \
                        .map_error(functools.partial(with_prefix, f"selectors[{idx}]"))
                case _:
                    return Result[GetContentFromHtmlConfigSelector, ValueErr].Error(
                        ValueInvalid(f"selectors[{idx}]", raw_selector)
                    ).map_error(lambda err: (err,))
        def validate_raw_selectors(raw_selectors: list[Any]) -> Result[tuple[GetContentFromHtmlConfigSelector, ...], tuple[ValueErr, ...]]:
            selectors_res = traverse_accumulating_with_index(
                raw_selectors, validate_raw_selector
            ).map(tuple)
            return selectors_res
        def validate_selectors() -> Result[tuple[GetContentFromHtmlConfigSelector, ...], tuple[ValueErr, ...]]:
            raw_selectors_res = parse_dict_field(data, "selectors", lambda selectors: selectors if isinstance(selectors, list) and selectors else None)\
                .map_error(lambda err: tuple([err]))
            return raw_selectors_res.bind(validate_raw_selectors)
        def validate_return_empty_result() -> Result[bool, ValueErr]:
            if "return_empty_result" not in data:
                return Result.Ok(False)
            return parse_dict_field(data, "return_empty_result", parse_bool_str)

        selectors_res = validate_selectors()
        return_empty_result_res = validate_return_empty_result()
        config_res = apply(GetContentFromHtmlConfig, lambda errs: errs, selectors_res, return_empty_result_res)
        return config_res

class AbsentOrNone:
    '''Field absent or None'''

@dataclass(frozen=True)
class GetContentFromHtmlInput:
    content: str | AbsentOrNone
    data: DataDto

class GetContentFromHtmlHandler(CustomActionHandler[GetContentFromHtmlConfig, list[GetContentFromHtmlInput]]):
    @property
    def action_name(self) -> ActionName:
        return ActionName("getcontentfromhtml")

    def validate_config(self, raw_config: dict[str, Any]) -> Result[GetContentFromHtmlConfig, Any]:
        return GetContentFromHtmlConfig.from_dict(raw_config).map_error(format_value_errors)

    def validate_input(self, _: GetContentFromHtmlConfig, dto_list: list[DataDto]) -> Result[list[GetContentFromHtmlInput], Any]:
        def validate_content(dto: DataDto) -> Result[str | AbsentOrNone, ValueErr]:
            if "content" not in dto:
                return Result.Ok(AbsentOrNone())
            match dto["content"]:
                case str() as str_val:
                    return Result.Ok(str_val)
                case None:
                    return Result.Ok(AbsentOrNone())
                case invalid_val:
                    return Result.Error(ValueInvalid("content", invalid_val))

        def prefixed_validator(idx: int, dto: DataDto):
            return validate_content(dto)\
                .map(lambda content: GetContentFromHtmlInput(content, dto))\
                .map_error(lambda err: (err,))\
                .map_error(functools.partial(with_prefix, f"input_data[{idx}]"))

        return traverse_accumulating_with_index(dto_list, prefixed_validator)\
            .map_error(format_value_errors)

    async def handle(self, config: GetContentFromHtmlConfig, input_list: list[GetContentFromHtmlInput]) -> CompletedResult:
        def get_content_from_input(input: DataDto, selector: GetContentFromHtmlConfigSelector) -> list[DataDto]:
            if "content" not in input:
                return [input]
            return selector.process_matches(input["content"], input)
        def record_to_input(item: GetContentFromHtmlInput, selector: GetContentFromHtmlConfigSelector) -> list[DataDto]:
            match item.content:
                case AbsentOrNone():
                    return [item.data]
                case str() as content:
                    return selector.process_matches(content, item.data)
        @ex_to_error_result(Error.from_exception)
        def get_content_from_record_list(record_list: list[GetContentFromHtmlInput], selector: GetContentFromHtmlConfigSelector) -> list[DataDto]:
            return functools.reduce(lambda acc, item: acc + record_to_input(item, selector), record_list, [])
        @ex_to_error_result(Error.from_exception)
        def get_content_from_input_list(input_list: list[DataDto], selector: GetContentFromHtmlConfigSelector) -> list[DataDto]:
            return functools.reduce(lambda acc, curr: acc + get_content_from_input(curr, selector), input_list, [])
        def ok_to_completed_result(result_data: list[DataDto]) -> CompletedResult:
            # return_empty_result is consumed here because the
            # ReturnEmptyResultDecorator (spec H-2) is not yet implemented.
            return CompletedWith.Data(result_data) if result_data or config.return_empty_result else CompletedWith.NoData()
        def err_to_completed_result(err: Error) -> CompletedResult:
            return CompletedWith.Error(str(err))

        # The first selector consumes the validated input records (DES-2);
        # later selectors chain over the produced DataDto list as before.
        # config.selectors is guaranteed non-empty by config validation.
        # ex_to_error_result already returns Result[list[DataDto], Error];
        # do not wrap it again.
        initial_res: Result[list[DataDto], Error] = get_content_from_record_list(input_list, config.selectors[0])
        res = functools.reduce(lambda acc_res, selector: acc_res.bind(lambda acc: get_content_from_input_list(acc, selector)), config.selectors[1:], initial_res)
        return res.map(ok_to_completed_result).default_with(err_to_completed_result)