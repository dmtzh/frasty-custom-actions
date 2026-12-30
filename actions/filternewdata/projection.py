from dataclasses import dataclass

import jmespath
from expression import Result

from shared.customtypes import Error
from shared.pipeline.actionhandler import DataDto
from shared.utils.parse import NonEmptyStr


# ============================================================================
# ProjectionError
# ============================================================================

@dataclass(frozen=True)
class ProjectionError(Error):
    """
    Error type for projection-related failures.

    Carries the source JMESPath expression alongside the message, so the error
    is self-contained: consumers (e.g. the handler's operation reporting) read
    it from the error instead of the resolver. The resolver recovers the source
    from ``compiled.expression``.

    Common error messages:
      - "invalid 'projection' value: <details>"
      - "projection returned None (field may be missing or value is null)"
      - "JMESPath runtime error: <details>"
    """
    expression: str


# ============================================================================
# ProjectionResolver — union of identity and compiled variants
# ============================================================================

@dataclass(frozen=True)
class IdentityProjectionResolver:
    """
    Identity-mode resolver: returns the dto unchanged (no projection).

    Used when no projection expression is configured. `apply` returns the dto
    directly — it never fails, so there is no error channel and no expression
    to report.
    """

    def apply(self, dto: DataDto) -> DataDto:
        """Return the dto unchanged."""
        return dto


@dataclass(frozen=True)
class CompiledProjectionResolver:
    """
    Compiled-mode resolver: applies a compiled JMESPath expression to the dto.

    The source expression is not stored separately — it is recovered from
    ``compiled.expression`` and carried on the ProjectionError each failure
    returns.

    Key behaviors:
      - If projection returns dict: returns as-is
      - If projection returns scalar/list: wraps it in {"value": result} for uniform comparison
      - If projection returns None: returns Result.Error (fail-fast)
      - JMESPath runtime errors are caught and returned as Result.Error
    """

    compiled: jmespath.parser.ParsedResult

    def apply(self, dto: DataDto) -> Result[DataDto, ProjectionError]:
        """
        Apply the compiled JMESPath projection to a single DataDto.

        Returns:
            Result.Ok(projection) on success (dict as-is; scalar/list wrapped in {"value": ...}).
            Result.Error(ProjectionError) if projection returns None or JMESPath raises.
        """
        try:
            result = self.compiled.search(dto)
        except Exception as e:
            return Result.Error(ProjectionError(f"JMESPath runtime error: {e}", expression=self.compiled.expression))

        if result is None:
            return Result.Error(ProjectionError("projection returned None (field may be missing or value is null)", expression=self.compiled.expression))

        if not isinstance(result, dict):
            result = {"value": result}

        return Result.Ok(result)


type ProjectionResolver = IdentityProjectionResolver | CompiledProjectionResolver


def create_projection_resolver(
    projection: NonEmptyStr | None
) -> Result[ProjectionResolver, ProjectionError]:
    """
    Create a ProjectionResolver from a JMESPath expression string.
    
    It validates JMESPath syntax at construction time (fail-fast).
    
    Args:
        projection: JMESPath expression string, or None for identity mode.
    
    Returns:
        Result.Ok(ProjectionResolver) on success:
          - If projection is None: returns an IdentityProjectionResolver
          - If projection is valid: returns a CompiledProjectionResolver
        Result.Error(ProjectionError) on failure:
          - If JMESPath syntax is invalid
    
    Notes:
      - Never raises exceptions; all errors returned via Result
      - Syntax validation occurs here, not at runtime
      - Runtime errors (missing fields) handled in the resolver's apply()
    
    Examples:
      >>> create_projection_resolver(None)
      Result.Ok(IdentityProjectionResolver())
      
      >>> create_projection_resolver("user.name")
      Result.Ok(CompiledProjectionResolver(compiled))
      
      >>> create_projection_resolver("invalid[[[syntax")
      Result.Error(ProjectionError("invalid 'projection' value: ...", expression="invalid[[[syntax"))
    """
    # Identity mode
    if projection is None:
        return Result.Ok(IdentityProjectionResolver())
    
    # Compile JMESPath with error handling
    try:
        compiled = jmespath.compile(projection)
        return Result.Ok(CompiledProjectionResolver(compiled))
    except Exception as e:
        error = ProjectionError(f"invalid 'projection' value: {e}", expression=projection)
        return Result.Error(error)