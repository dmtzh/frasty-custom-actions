from dataclasses import dataclass
import functools
import re
from typing import Any

from expression import Result

from shared.action import ActionName
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import Error
from shared.pipeline.actionhandler import DataDto
from shared.utils.exceptiondecorators import ex_to_error_result
from shared.utils.parse import NonEmptyStr, parse_dict_field
from shared.utils.result import traverse_accumulating_with_index
from shared.validation import format_value_errors, ValueError as ValueErr, ValueDuplicate, ValueInvalid, ValueMissing, with_prefix

from customactionhandler import CustomActionHandler

# Annotated as the decorated wrapper's actual return type: the raw function returns
# str; unexpected exceptions are converted to Error by the
# decorator (matching how ex_to_error_result is typed).
@ex_to_error_result(Error.from_exception)
def _normalize_text(text: str) -> str:
    """
    Normalizes the text by cleaning HTML tags 
    and whitespace, according to the defined architectural specifications.
    
    Args:
        text: text to be normalized.
        
    Returns:
        normalized text value.
    """
    # 1.1. Remove whitespace strictly BETWEEN two closing HTML tags.
    # Example: "</p >  \n  </li >" becomes "</p ></li >"
    text = re.sub(r'(</[^>]+>)\s+(</[^>]+>)', r'\1\2', text, flags=re.IGNORECASE)
    
    # 1.2a. Replace the LAST </li> (the one immediately followed by </ul> or </ol>) with a dot and a space.
    # The positive lookahead (?=\s*</[uo]l>) ensures we only target the final list item.
    text = re.sub(r'</li\s*>(?=\s*</[uo]l>)', '. ', text, flags=re.IGNORECASE)
    
    # 1.2b. Replace all REMAINING </li> tags with a semicolon and a space.
    text = re.sub(r'</li\s*>', '; ', text, flags=re.IGNORECASE)
    
    # 1.3. Conditionally replace <br> variants with a dot and a space 
    # if followed by optional whitespace and an uppercase letter (Latin A-Z or Cyrillic А-ЯЁ).
    text = re.sub(r'<br\s*/?>(?=\s*[A-ZА-ЯЁ])', '. ', text, flags=re.IGNORECASE)
    
    # 1.4. Replace any remaining <br> variants with a single space.
    text = re.sub(r'<br\s*/?>', ' ', text, flags=re.IGNORECASE)
    
    # 1.5. Replace other closing block tags (like </p>) with a single space.
    text = re.sub(r'</p\s*>', ' ', text, flags=re.IGNORECASE)
    
    # 1.5a. NEW: Replace opening <ul> or <ol> tags with ': ' to properly introduce the list.
    text = re.sub(r'<[uo]l\s*>', ': ', text, flags=re.IGNORECASE)
    
    # 1.6. Remove all remaining HTML tags (opening tags, inline tags, </ul>, </ol>, etc.).
    text = re.sub(r'<[^>]+>', '', text)
    
    # 1.7. Typographic normalization: remove any whitespace immediately preceding a dot, semicolon, or colon.
    # This fixes artifacts like " ;", " .", or " :" into ";", ".", or ":"
    text = re.sub(r'\s+([.;:])', r'\1', text)
    
    # 1.7a. FIX PUNCTUATION ARTIFACTS: Replace any sequence of punctuation marks 
    # with the FIRST character of that sequence. 
    # Example: ",;" becomes ",", ".." becomes ".", ": :" becomes ":".
    # This preserves the original punctuation and discards artificially added duplicates.
    text = re.sub(r'([.,;:!?])[.,;:!?]+', r'\1', text)
    
    # 1.8. Collapse any sequence of whitespace characters into a single space.
    text = re.sub(r'\s+', ' ', text)
    
    # 1.9. Remove leading and trailing whitespace.
    text = text.strip()

    return text

@dataclass(frozen=True)
class NormalizeTextConfig:
    field_name: NonEmptyStr

    @staticmethod
    def from_dict(data: dict[str, Any]) -> Result["NormalizeTextConfig", tuple[ValueErr, ...]]:
        field_name_res = parse_dict_field(data, "field_name", NonEmptyStr.parse)
        return field_name_res.map(NormalizeTextConfig).map_error(lambda err: tuple([err]))

class AbsentOrNone:
    '''Field absent or None'''

@dataclass(frozen=True)
class NormalizeTextInput:
    value: str | AbsentOrNone
    data: DataDto

class NormalizeTextHandler(CustomActionHandler[NormalizeTextConfig, list[NormalizeTextInput]]):
    @property
    def action_name(self) -> ActionName:
        return ActionName("normalizetext")
    
    def validate_config(self, raw_config: dict[str, Any]) -> Result[NormalizeTextConfig, Any]:
        return NormalizeTextConfig.from_dict(raw_config).map_error(format_value_errors)
    
    def validate_input(self, config: NormalizeTextConfig, dto_list: list[DataDto]) -> Result[list[NormalizeTextInput], Any]:
        def validate_value(dto: DataDto, field_name: NonEmptyStr) -> Result[str | AbsentOrNone, ValueErr]:
            if field_name in dto:
                # Validate the type of the value.
                match dto[field_name]:
                    case str() as str_val:
                        return Result.Ok(str_val)
                    case None:
                        return Result.Ok(AbsentOrNone())
                    case invalid_val:
                        # Report ValueInvalid if it is not a string or None.
                        return Result.Error(ValueInvalid(str(field_name), invalid_val))
            else:
                return Result.Ok(AbsentOrNone())

        def prefixed_validator(idx: int, dto: DataDto):
            return validate_value(dto, config.field_name)\
                .map(lambda field_val: NormalizeTextInput(field_val, dto))\
                .map_error(lambda err: tuple([err]))\
                .map_error(functools.partial(with_prefix, f"input_data[{idx}]"))

        return traverse_accumulating_with_index(dto_list, prefixed_validator)\
            .map_error(format_value_errors)
    
    async def handle(self, config: NormalizeTextConfig, input_list: list[NormalizeTextInput]) -> CompletedResult:
        # Per-item errors are located with the element index.
        def prefixed_normalize_text(idx: int, input: NormalizeTextInput) -> Result[DataDto, Error]:
            match input.value:
                case str() as str_value:
                    normalized_text_res = _normalize_text(str_value)
                    # 2. Return a new dictionary with the normalized value (immutable merge —
                    # the input dictionary is never mutated).
                    return normalized_text_res.map(lambda text: input.data | {config.field_name: text})\
                        .map_error(lambda err: Error(f"input_data[{idx}].{config.field_name}: {err.message}"))
                case _:
                    return Result.Ok(input.data)
        def ok_to_completed_result(result_data: list[DataDto]):
            return CompletedWith.Data(result_data) if result_data else CompletedWith.NoData()
        def err_to_completed_result(errs: tuple[Error, ...]) -> CompletedResult:
            return CompletedWith.Error(str(errs))

        res = traverse_accumulating_with_index(input_list, prefixed_normalize_text)
        return res.map(ok_to_completed_result).default_with(err_to_completed_result)
