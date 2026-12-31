from collections.abc import Callable
import re
from typing import Any

from expression import Result
import jmespath

from shared.action import ActionName
from shared.completedresult import CompletedWith, CompletedResult
from shared.customtypes import DefinitionIdValue, Error, ValueProcessingError, format_value_processing_errors
from shared.definition import DefinitionAdapter, StepsMissing
from shared.pipeline.actionhandler import DataDto
from shared.utils.parse import parse_val
from shared.utils.result import traverse_accumulating_with_index
from shared.validation import (
    ValueMissing,
    ValueError as ValueErr,
    format_value_errors
)

from customactionhandler import CustomActionHandler

from .config import InputToActionsConfig

type InputToActionsInput = list[DataDto]

class JmesPathInputResolver:
    def __init__(self, input: DataDto) -> None:
        self._input = input

    def __call__(self, path: str) -> Any:
        # Special case: "@" resolves to the entire input data context
        if path == "@":
            return self._input
        
        # Construct a safe JMESPath expression by quoting each part of the path
        expression = ".".join(f'"{path_item.strip()}"' for path_item in path.split("."))
        return jmespath.search(expression, self._input)

def _resolve_input_to_actions(
    actions: list[DataDto],
    resolver: Callable[[str], Any],
    pattern: str = r'\{\{\s*([\w.@]+)\s*\}\}'
) -> Any:
    """
    Recursively walks through actions, replacing {{param}} with results from resolver(param).
    Returns a new structure (immutable), original config is not modified.
    """
    compiled = re.compile(pattern)

    def _walk(node: Any) -> Any:
        if isinstance(node, dict):
            return {k: _walk(v) for k, v in node.items()}
        elif isinstance(node, list):
            return [_walk(item) for item in node]
        elif isinstance(node, str):
            # Optimization: if the string is entirely a parameter, return the value as-is
            stripped = node.strip()
            if compiled.fullmatch(stripped):
                param_name = stripped[2:-2].strip()
                return resolver(param_name)

            # Otherwise - substitution in text with conversion to str
            def _replacer(match: re.Match) -> str:
                match resolver(match.group(1)):
                    case None:
                        return "null"
                    case resolved_value:
                        return str(resolved_value)

            return compiled.sub(_replacer, node)
        # Numbers, bools, null pass through unchanged
        return node

    return _walk(actions)

def _input_item_to_actions(config: InputToActionsConfig, input: DataDto) -> list[DataDto]:
    """Apply exclude_when filtering and template resolution to one input item's action templates."""
    resolver = JmesPathInputResolver(input)
    filtered_actions = []

    for action_template in config.actions:
        # 1. Check exclusion condition
        exclude_expr = action_template.get('exclude_when')

        if exclude_expr is not None and isinstance(exclude_expr, str):
            # 2. Evaluate the JMESPath expression against the input data
            try:
                should_exclude = jmespath.search(exclude_expr, input)
            except Exception:
                # In case of JMESPath parsing error, fail-safe: do not exclude
                should_exclude = False

            # Interpret result: None, False, 0, "" are considered falsy (do not exclude)
            if should_exclude:
                continue # Skip this action

        # 3. Clone the action without the 'exclude_when' field
        # This ensures the final Definition structure is valid
        action_copy = {k: v for k, v in action_template.items() if k != 'exclude_when'}

        # 4. Apply standard template resolution to the remaining fields
        resolved_action = _resolve_input_to_actions([action_copy], resolver)[0]

        filtered_actions.append(resolved_action)

    return filtered_actions

def _input_item_to_definition_with_id(config: InputToActionsConfig, input: DataDto) -> Result[dict[str, Any], StepsMissing | list[ValueErr]]:
    """Resolve one input item into a {definition_id, definition} pair; raw adapter error (StepsMissing | list[ValueErr]) on failure."""
    raw_definition = _input_item_to_actions(config, input)
    definition_res = DefinitionAdapter.from_list(raw_definition)
    return definition_res.map(lambda _: {
        "definition_id": DefinitionIdValue.new_id().to_value_with_checksum(),
        "definition": raw_definition
    })

class InputToActionsHandler(CustomActionHandler[InputToActionsConfig, InputToActionsInput]):
    @property
    def action_name(self) -> ActionName:
        return ActionName("inputtoactions")

    def validate_config(self, raw_config: dict[str, Any]) -> Result[InputToActionsConfig, Any]:
        return InputToActionsConfig.from_dict(raw_config).map_error(format_value_errors)

    def validate_input(
        self, _: InputToActionsConfig, dto_list: list[DataDto]
    ) -> Result[InputToActionsInput, Any]:
        """
        Fail-Fast validation of input data.

        Validates that input list is non-empty and each element is a non-empty dict (DataDto).
        All errors carry the element index in the value name (input_data[idx]) for precise location.
        """
        if not dto_list:
            return Result.Error(format_value_errors((ValueMissing("input_data"),)))

        def validate_item(idx: int, dto: DataDto) -> Result[DataDto, ValueErr]:
            return parse_val(dto, f"input_data[{idx}]", lambda v: v if isinstance(v, dict) and v else None)

        return traverse_accumulating_with_index(dto_list, validate_item) \
            .map_error(format_value_errors)

    async def handle(self, config: InputToActionsConfig, input: InputToActionsInput) -> CompletedResult:
        # DEC-1/DES-2: input stays list[DataDto] — each item transforms independently and no
        # validated value is paired with a payload. DES-4: the traverse fold is synchronous
        # (no awaits), so a plain body is correct.
        def ok_to_completed_result(output: InputToActionsInput) -> CompletedResult:
            """H-2: non-empty data -> Data; empty -> NoData (ReturnEmptyResultDecorator would upgrade later)."""
            return CompletedWith.Data(output) if output else CompletedWith.NoData()

        def err_to_completed_result(err: tuple[ValueProcessingError, ...]) -> CompletedResult:
            return CompletedWith.Error(format_value_processing_errors(err))

        output_res = traverse_accumulating_with_index(
            input,
            lambda idx, item: _input_item_to_definition_with_id(config, item)
                .map_error(lambda err: ValueProcessingError(
                    name=f"input_data[{idx}]",
                    value=item,
                    operation="resolve actions and adapt definition",
                    cause=Error.from_error(err),
                )),
        )
        return output_res.map(ok_to_completed_result).default_with(err_to_completed_result)
