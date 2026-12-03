from dataclasses import dataclass
from typing import Any

from expression import Result

from shared.utils.parse import (
    DefaultValue,
    NonEmptyStr,
    parse_bool_str,
    parse_dict_field,
    parse_optional_default_value,
)
from shared.utils.result import apply3
from shared.validation import ValueError as ValueErr, format_value_errors


@dataclass(frozen=True)
class FetchDataConfig:
    """
    Configuration for the FetchDataHandler action.

    Fields:
        storage_name: Name of the storage registered in StorageRegistry.
            Used to resolve the StorageClient function at runtime.
        id_field_name: Key in each DataDto that holds the string ID to look up.
        output_field_name: Key that will be added to each DataDto with the
            fetched data (or default_value if not found).
        default_value: Value to write into output_field_name when the storage
            returns None for a given ID. If None (i.e. the key was absent in
            the raw config), the output_field_name key is NOT added to the
            resulting DataDto, preserving its original structure.
        fail_on_missing: If True and at least one ID is missing from the
            storage (and no default_value is specified), the step completes
            with CompletedWith.Error.
        return_empty_result: If True, an empty output list produces
            CompletedWith.Data([]); otherwise CompletedWith.NoData().
    """
    storage_name: NonEmptyStr
    id_field_name: NonEmptyStr
    output_field_name: NonEmptyStr
    default_value: DefaultValue | None
    fail_on_missing: bool
    return_empty_result: bool

    @staticmethod
    def from_dict(data: dict[str, Any]) -> Result['FetchDataConfig', tuple[ValueErr, ...]]:
        """
        Parse and validate a raw configuration dictionary into a FetchDataConfig.

        Required keys:
            - "storage_name": non-empty string
            - "id_field_name": non-empty string
            - "output_field_name": non-empty string

        Optional keys:
            - "default_value": any value (including null). Absence means the
              output_field_name key will not be added for missing IDs.
            - "fail_on_missing": "true"/"false" string. Default: False.
            - "return_empty_result": "true"/"false" string. Default: False.

        Returns:
            Result.Ok(FetchDataConfig) on success,
            Result.Error(tuple[ValueErr]) with the accumulated typed validation errors.
        """

        # --- Required fields: three independent NonEmptyStr values ---
        def validate_storage_name() -> Result[NonEmptyStr, ValueErr]:
            return parse_dict_field(data, "storage_name", NonEmptyStr.parse)

        def validate_id_field_name() -> Result[NonEmptyStr, ValueErr]:
            return parse_dict_field(data, "id_field_name", NonEmptyStr.parse)

        def validate_output_field_name() -> Result[NonEmptyStr, ValueErr]:
            return parse_dict_field(data, "output_field_name", NonEmptyStr.parse)

        # --- Optional: fail_on_missing (default False) ---
        def validate_fail_on_missing() -> Result[bool, ValueErr]:
            if "fail_on_missing" not in data:
                return Result.Ok(False)
            return parse_dict_field(data, "fail_on_missing", parse_bool_str)

        # --- Optional: return_empty_result (default False) ---
        def validate_return_empty_result() -> Result[bool, ValueErr]:
            if "return_empty_result" not in data:
                return Result.Ok(False)
            return parse_dict_field(data, "return_empty_result", parse_bool_str)

        # --- Optional: default_value (sentinel via DefaultValue | None) ---
        opt_default_value = parse_optional_default_value(data)

        # --- Combine the three required fields, then the optional bool fields.
        # All error channels accumulate: a failure in a required field still
        # reports errors from the optional fields. ---
        three_required_res = apply3(
            lambda storage_name, id_field_name, output_field_name: (
                storage_name, id_field_name, output_field_name
            ),
            lambda errs: errs,
            validate_storage_name(),
            validate_id_field_name(),
            validate_output_field_name(),
        )
        config_res = apply3(
            lambda three_required, fail_on_missing, return_empty_result: \
                FetchDataConfig(*three_required, opt_default_value, fail_on_missing, return_empty_result),
            lambda errs: errs,
            three_required_res,
            validate_fail_on_missing(),
            validate_return_empty_result(),
        )
        return config_res
