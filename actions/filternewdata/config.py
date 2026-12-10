from dataclasses import dataclass
from enum import StrEnum
import functools
from typing import Any

from expression import Result

from shared.utils.parse import NonEmptyStr, parse_dict_field
from shared.utils.result import apply3
from shared.utils.string import strip_and_lowercase
from shared.validation import ValueError as ValueErr, ValueInvalid

from .projection import ProjectionResolver, create_projection_resolver


class CompareTo(StrEnum):
    ALL = "all"
    LAST = "last"
    ALL_READONLY = "all_readonly"
    LAST_READONLY = "last_readonly"

    @staticmethod
    def parse(value: Any) -> 'CompareTo | None':
        if not isinstance(value, str):
            return None
        match strip_and_lowercase(value):
            case CompareTo.ALL.value:
                return CompareTo.ALL
            case CompareTo.LAST.value:
                return CompareTo.LAST
            case CompareTo.ALL_READONLY.value:
                return CompareTo.ALL_READONLY
            case CompareTo.LAST_READONLY.value:
                return CompareTo.LAST_READONLY
            case _:
                return None


@dataclass(frozen=True)
class FilterNewDataConfig:
    set_name: NonEmptyStr
    compare_to: CompareTo
    resolver: ProjectionResolver

    @staticmethod
    def from_dict(data: dict[str, Any]) -> Result['FilterNewDataConfig', tuple[ValueErr, ...]]:
        def validate_set_name() -> Result[NonEmptyStr, ValueErr]:
            return parse_dict_field(data, "set_name", NonEmptyStr.parse)

        def validate_compare_to() -> Result[CompareTo, ValueErr]:
            # Optional field: default to ALL if not provided
            if "compare_to" not in data:
                return Result.Ok(CompareTo.ALL)
            return parse_dict_field(data, "compare_to", CompareTo.parse)

        def validate_projection() -> Result[ProjectionResolver, ValueErr]:
            def create_projection_resolver_wrapper(projection: NonEmptyStr | None):
                # ProjectionError is mapped to ValueInvalid for consistency
                return create_projection_resolver(projection)\
                    .map_error(functools.partial(ValueInvalid, "projection"))
            # Optional field: default to identity resolver if not provided
            if "projection" not in data:
                return create_projection_resolver_wrapper(None)
            # Step 1: validate as NonEmptyStr (presence, type, non-empty)
            non_empty_res = parse_dict_field(data, "projection", NonEmptyStr.parse)
            # Step 2: compile JMESPath expression via create_projection_resolver
            resolver_res = non_empty_res.bind(lambda ne_str: create_projection_resolver_wrapper(ne_str))
            return resolver_res

        set_name_res = validate_set_name()
        compare_to_res = validate_compare_to()
        resolver_res = validate_projection()

        config_res = apply3(FilterNewDataConfig, lambda errs: errs, set_name_res, compare_to_res, resolver_res)
        return config_res