import re
from typing import Any

import jmespath

from shared.pipeline.actionhandler import DataDto

# Template-parameter charset (plus whitespace): a path made only of these characters is a
# simple dotted path and gets per-part quoting; anything else is a raw jmespath expression.
_SIMPLE_PATH = re.compile(r"[\w.@\s]*")


class JmesPathInputResolver:
    def __init__(self, input: DataDto | list[Any]) -> None:
        self._input = input

    def __call__(self, path: str) -> Any:
        # Special case: "@" resolves to the entire input data context
        if path == "@":
            return self._input

        # A leading "@" is the root marker: strip it (plus one following dot) so the
        # rest navigates from the input root instead of becoming a literal "@" key.
        if path.startswith("@"):
            path = path[1:]
            if path.startswith("."):
                path = path[1:]

        # Simple dotted paths are quoted per part (literal-key semantics for template params);
        # paths with jmespath syntax (brackets, parens, operators) pass through as raw expressions.
        if _SIMPLE_PATH.fullmatch(path):
            expression = ".".join(f'"{path_item.strip()}"' for path_item in path.split("."))
        else:
            expression = path
        return jmespath.search(expression, self._input)


def jmespath_input_resolver(data: DataDto, path: str) -> Any:
    """Resolve one path against one input item; the single jmespath entry point for inputtoactions.

    Injected into InputToActionsHandler (DES-6 isolation, DEC-2/ARCH-4 callable injection).
    """
    return JmesPathInputResolver(data)(path)