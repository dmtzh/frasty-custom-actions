import pytest
from expression import Result

from actions.inputtoactions.handler import InputToActionsHandler, JmesPathInputResolver
from actions.inputtoactions.config import InputToActionsConfig
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import DefinitionIdValue


class TestInputToActionsHandlerValidateInput:
    """Unit tests for InputToActionsHandler.validate_input with indexed errors."""

    @pytest.fixture
    def handler(self):
        return InputToActionsHandler()

    @pytest.fixture
    def config(self):
        """Minimal valid config for validate_input (not used by implementation)."""
        return InputToActionsConfig(actions=[{"action": "test"}])

    # --- Helpers ---

    @staticmethod
    def _get_ok(res: Result):
        """Extract Ok value from Result using pattern matching."""
        match res:
            case Result(tag="ok", ok=value):
                return value
            case _:
                pytest.fail(f"Expected Ok, got Error: {res}")

    @staticmethod
    def _get_error(res: Result):
        """Extract Error value from Result using pattern matching."""
        match res:
            case Result(tag="error", error=err):
                return err
            case _:
                pytest.fail(f"Expected Error, got Ok: {res}")

    # --- Success cases ---

    def test_valid_single_element(self, handler, config):
        dto_list = [{"key": "value"}]
        res = handler.validate_input(config, dto_list)

        result = self._get_ok(res)
        assert result == dto_list

    def test_valid_multiple_elements(self, handler, config):
        dto_list = [
            {"id": 1, "name": "alice"},
            {"id": 2, "name": "bob"},
            {"id": 3, "name": "charlie"},
        ]
        res = handler.validate_input(config, dto_list)

        result = self._get_ok(res)
        assert len(result) == 3
        assert result[1]["name"] == "bob"

    def test_valid_empty_dict_element(self, handler, config):
        """Empty dict is invalid — each item must be a non-empty dict (parse_val contract)."""
        dto_list = [{}]
        res = handler.validate_input(config, dto_list)

        err = self._get_error(res)
        assert "input_data[0]" in err

    def test_valid_mixed_content_dicts(self, handler, config):
        """Dicts with various value types are valid."""
        dto_list = [
            {"str": "value", "int": 42, "float": 3.14},
            {"bool": True, "none": None, "list": [1, 2, 3]},
            {"nested": {"key": "value"}},
        ]
        res = handler.validate_input(config, dto_list)

        result = self._get_ok(res)
        assert len(result) == 3

    # --- Empty list error ---

    def test_empty_list_returns_error(self, handler, config):
        res = handler.validate_input(config, [])

        err = self._get_error(res)
        assert isinstance(err, str)
        assert err == "'input_data' is missing"

    def test_empty_list_error_is_formatted_string(self, handler, config):
        res = handler.validate_input(config, [])

        err = self._get_error(res)
        # Error must be a formatted string, not a raw ValueErr object
        assert isinstance(err, str)
        assert "missing" in err

    # --- Invalid element type errors ---

    def test_invalid_element_string(self, handler, config):
        res = handler.validate_input(config, ["not_a_dict"])

        err = self._get_error(res)
        assert isinstance(err, str)
        assert "input_data[0]" in err
        assert "not_a_dict" in err
        assert "invalid" in err

    def test_invalid_element_integer(self, handler, config):
        res = handler.validate_input(config, [42])

        err = self._get_error(res)
        assert isinstance(err, str)
        assert "input_data[0]" in err
        assert "42" in err

    def test_invalid_element_none(self, handler, config):
        res = handler.validate_input(config, [None])

        err = self._get_error(res)
        assert isinstance(err, str)
        assert "input_data[0]" in err
        assert "None" in err

    def test_invalid_element_list(self, handler, config):
        res = handler.validate_input(config, [[1, 2, 3]])

        err = self._get_error(res)
        assert isinstance(err, str)
        assert "input_data[0]" in err

    def test_invalid_element_bool(self, handler, config):
        res = handler.validate_input(config, [True])

        err = self._get_error(res)
        assert isinstance(err, str)
        assert "input_data[0]" in err

    # --- Indexed error accumulation ---

    def test_multiple_invalid_elements_accumulate(self, handler, config):
        dto_list = ["bad1", {"valid": True}, "bad2", 42]
        res = handler.validate_input(config, dto_list)

        err = self._get_error(res)
        assert isinstance(err, str)

        # Errors at indices 0, 2, 3; index 1 is valid
        assert "input_data[0]" in err
        assert "input_data[2]" in err
        assert "input_data[3]" in err
        # Valid element at index 1 should NOT appear in errors
        assert "input_data[1]" not in err

    def test_all_elements_invalid(self, handler, config):
        dto_list = ["a", "b", "c"]
        res = handler.validate_input(config, dto_list)

        err = self._get_error(res)
        assert isinstance(err, str)
        assert "input_data[0]" in err
        assert "input_data[1]" in err
        assert "input_data[2]" in err

    def test_first_element_invalid_others_valid(self, handler, config):
        dto_list = ["invalid", {"ok": 1}, {"ok": 2}]
        res = handler.validate_input(config, dto_list)

        err = self._get_error(res)
        assert "input_data[0]" in err
        assert "input_data[1]" not in err
        assert "input_data[2]" not in err

    def test_last_element_invalid_others_valid(self, handler, config):
        dto_list = [{"ok": 1}, {"ok": 2}, "invalid"]
        res = handler.validate_input(config, dto_list)

        err = self._get_error(res)
        assert "input_data[0]" not in err
        assert "input_data[1]" not in err
        assert "input_data[2]" in err

    # --- Error format consistency ---

    def test_error_message_format_single(self, handler, config):
        res = handler.validate_input(config, ["bad"])

        err = self._get_error(res)
        # Expected: "'input_data[0]' value 'bad' is invalid"
        assert err.startswith("'input_data[0]' value")
        assert err.endswith("is invalid")

    def test_error_message_format_multiple(self, handler, config):
        res = handler.validate_input(config, ["a", "b"])

        err = self._get_error(res)
        # Multiple errors joined with comma
        assert ", " in err
        parts = err.split(", ")
        assert len(parts) == 2

    def test_error_preserves_original_value_repr(self, handler, config):
        """Invalid values should appear in error via repr()."""
        res = handler.validate_input(config, [{"nested": "but_not_dict"}])
        # This is actually valid — dict is dict
        self._get_ok(res)

        res = handler.validate_input(config, [["list_not_dict"]])
        err = self._get_error(res)
        assert "['list_not_dict']" in err

    # --- Return type contract ---

    def test_success_returns_equal_list(self, handler, config):
        """On success, an equal list of validated items is returned (new list, not the original)."""
        dto_list = [{"a": 1}]
        res = handler.validate_input(config, dto_list)

        result = self._get_ok(res)
        assert result == dto_list
        assert result is not dto_list

    def test_error_returns_string_not_raw_error(self, handler, config):
        """validate_input must return formatted string errors, not ValueErr objects."""
        res = handler.validate_input(config, ["bad"])

        err = self._get_error(res)
        assert isinstance(err, str)
        # Must NOT be a tuple of ValueErr or a raw ValueErr
        assert not isinstance(err, tuple)

    # --- Edge cases ---

    def test_single_valid_among_many_invalid(self, handler, config):
        dto_list = ["bad1", {"only_valid": True}, "bad2", None, 123]
        res = handler.validate_input(config, dto_list)

        err = self._get_error(res)
        # 4 errors: indices 0, 2, 3, 4
        assert "input_data[0]" in err
        assert "input_data[2]" in err
        assert "input_data[3]" in err
        assert "input_data[4]" in err
        assert "input_data[1]" not in err

    def test_large_list_with_single_invalid(self, handler, config):
        dto_list = [{"idx": i} for i in range(100)]
        dto_list[50] = "invalid_at_50" # type: ignore
        res = handler.validate_input(config, dto_list)

        err = self._get_error(res)
        assert "input_data[50]" in err
        # Only one error expected
        assert err.count("input_data[") == 1


# --- Shared helpers for handle-level characterization tests ---

async def _handle_one(handler: InputToActionsHandler, actions: list[dict], item: dict) -> CompletedResult:
    """Run handle with a single-item input list built from the given config actions."""
    config = InputToActionsConfig(actions=actions)
    return await handler.handle(config, [item])


def _definition_of(res: CompletedResult) -> list[dict]:
    """Extract the resolved definition list from a successful Data result."""
    match res:
        case CompletedWith.Data(data=[{"definition": definition}]):
            return definition
        case _:
            pytest.fail(f"Expected Data with a definition, got {res}")


class TestInputToActionsHandlerValidateConfig:
    """Unit tests for InputToActionsHandler.validate_config (delegation + H-3 error formatting)."""

    @pytest.fixture
    def handler(self):
        return InputToActionsHandler()

    def test_valid_config_delegates_to_from_dict(self, handler):
        """A valid raw config is parsed into InputToActionsConfig unchanged."""
        raw = {"actions": [{"action": "x", "foo": 1}]}
        res = handler.validate_config(raw)

        match res:
            case Result(tag="ok", ok=config):
                assert config.actions == [{"action": "x", "foo": 1}]
            case _:
                pytest.fail(f"Expected Ok, got Error: {res}")

    def test_missing_actions_key_returns_formatted_string(self, handler):
        """Invalid raw config yields a formatted string error, not raw ValueErr objects (H-3)."""
        res = handler.validate_config({})

        match res:
            case Result(tag="error", error=err):
                assert isinstance(err, str)
                assert err == "'actions' is missing"
            case _:
                pytest.fail(f"Expected Error, got Ok: {res}")

    def test_invalid_action_item_error_contains_index(self, handler):
        """Per-item config errors keep the actions[{idx}] index in the formatted message."""
        res = handler.validate_config({"actions": ["bad"]})

        match res:
            case Result(tag="error", error=err):
                assert isinstance(err, str)
                assert "actions[0]" in err
            case _:
                pytest.fail(f"Expected Error, got Ok: {res}")


class TestJmesPathInputResolver:
    """Unit tests for JmesPathInputResolver path resolution, including its quirks."""

    def test_at_resolves_whole_input(self):
        """'@' returns the entire DataDto as-is (identity)."""
        data = {"a": 1}
        resolver = JmesPathInputResolver(data)

        assert resolver("@") is data

    def test_simple_path(self):
        """A dotted path navigates nested keys."""
        resolver = JmesPathInputResolver({"a": {"b": [1, 2]}})

        assert resolver("a.b") == [1, 2]

    def test_path_parts_are_quoted_separately(self):
        """Each part is quoted independently, so 'a.b' navigates a->b, not the literal key 'a.b'."""
        resolver = JmesPathInputResolver({"a.b": 1, "a": {"b": 2}})

        assert resolver("a.b") == 2

    def test_missing_key_returns_none(self):
        """A path with no matching key resolves to None."""
        resolver = JmesPathInputResolver({"a": 1})

        assert resolver("b") is None

    def test_at_dot_uses_literal_at_key(self):
        """Quirk: '@.foo' becomes the literal key '@' -> 'foo', not root navigation."""
        resolver = JmesPathInputResolver({"@": {"foo": 1}, "foo": 99})

        assert resolver("@.foo") == 1

    def test_whitespace_in_path_parts_is_stripped(self):
        """Path parts are stripped before quoting, so 'a . b' resolves like 'a.b'."""
        resolver = JmesPathInputResolver({"a": {"b": 1}})

        assert resolver("a . b") == 1


class TestResolveInputToActions:
    """Characterization of {{param}} template resolution as exercised through handle."""

    @pytest.fixture
    def handler(self):
        return InputToActionsHandler()

    async def test_fullmatch_returns_dict_value_as_is(self, handler):
        """A template that fully matches a param returns the resolved value with original type."""
        res = await _handle_one(handler, [{"action": "x", "q": "{{v}}"}], {"v": {"k": 1}})

        definition = _definition_of(res)
        assert definition[0]["q"] == {"k": 1}

    async def test_fullmatch_returns_list_value_as_is(self, handler):
        """Fullmatch on a list-valued param returns the list as-is."""
        res = await _handle_one(handler, [{"action": "x", "q": "{{v}}"}], {"v": [1, 2]})

        definition = _definition_of(res)
        assert definition[0]["q"] == [1, 2]

    async def test_fullmatch_missing_param_returns_none_as_is(self, handler):
        """A fullmatch template on a missing param resolves to None (not 'null').

        Note: the action carries an extra non-None key because DefinitionAdapter
        drops None-valued keys from its input_data dict (an action whose only
        non-action key is None would fail with ValueMissing('input_data')).
        """
        res = await _handle_one(handler, [{"action": "x", "m": "{{missing}}", "foo": 1}], {})

        definition = _definition_of(res)
        assert definition[0]["m"] is None

    async def test_fullmatch_tolerates_surrounding_whitespace(self, handler):
        """Whitespace around a fullmatch template is tolerated; value returned as-is."""
        res = await _handle_one(handler, [{"action": "x", "w": " {{v}} "}], {"v": {"k": 1}})

        definition = _definition_of(res)
        assert definition[0]["w"] == {"k": 1}

    async def test_in_text_substitution_uses_str_conversion(self, handler):
        """In-text substitution renders resolved values via str() — dict becomes its Python repr."""
        res = await _handle_one(handler, [{"action": "x", "d": "val={{v}}"}], {"v": {"k": 1}})

        definition = _definition_of(res)
        assert definition[0]["d"] == "val={'k': 1}"

    async def test_in_text_substitution_list_uses_str_conversion(self, handler):
        """In-text substitution renders a list-valued param via str() as well."""
        res = await _handle_one(handler, [{"action": "x", "d": "val={{v}}"}], {"v": [1, 2]})

        definition = _definition_of(res)
        assert definition[0]["d"] == "val=[1, 2]"

    async def test_in_text_missing_param_renders_null(self, handler):
        """A missing param in in-text substitution renders as the literal string 'null'."""
        res = await _handle_one(handler, [{"action": "x", "mm": "x {{missing}}"}], {})

        definition = _definition_of(res)
        assert definition[0]["mm"] == "x null"

    async def test_non_str_nodes_pass_through_unchanged(self, handler):
        """Numbers, bools, and None values pass through resolution unchanged."""
        res = await _handle_one(
            handler,
            [{"action": "x", "a": 42, "b": True, "c": None}],
            {"v": "str"},
        )

        definition = _definition_of(res)
        assert definition[0]["a"] == 42
        assert definition[0]["b"] is True
        assert definition[0]["c"] is None

    async def test_nested_containers_are_walked(self, handler):
        """Templates inside nested lists/dicts are resolved during the walk."""
        res = await _handle_one(
            handler,
            [{"action": "x", "d": [1, "{{v}}"], "e": {"f": "{{v}}"}}],
            {"v": "str"},
        )

        definition = _definition_of(res)
        assert definition[0]["d"] == [1, "str"]
        assert definition[0]["e"] == {"f": "str"}


class TestExcludeWhen:
    """Characterization of exclude_when filtering as exercised through handle."""

    @pytest.fixture
    def handler(self):
        return InputToActionsHandler()

    async def test_truthy_result_excludes_action(self, handler):
        """A truthy jmespath result excludes the action from the output."""
        res = await _handle_one(
            handler,
            [{"action": "x", "foo": 1, "exclude_when": "flag"}, {"action": "y", "foo": 2}],
            {"flag": True},
        )

        definition = _definition_of(res)
        assert [a["action"] for a in definition] == ["y"]

    @pytest.mark.parametrize("flag_value", [None, False, 0, ""])
    async def test_falsy_results_do_not_exclude(self, handler, flag_value):
        """Falsy jmespath results (None/False/0/empty string) keep the action."""
        res = await _handle_one(
            handler,
            [{"action": "x", "foo": 1, "exclude_when": "flag"}],
            {"flag": flag_value},
        )

        definition = _definition_of(res)
        assert [a["action"] for a in definition] == ["x"]

    async def test_non_string_expression_is_ignored(self, handler):
        """A non-string exclude_when is silently ignored; the action is included."""
        res = await _handle_one(
            handler,
            [{"action": "x", "foo": 1, "exclude_when": 42}],
            {"flag": True},
        )

        definition = _definition_of(res)
        assert [a["action"] for a in definition] == ["x"]

    async def test_invalid_expression_fails_safe_no_exclude(self, handler):
        """A jmespath parse error fails safe: the action is included."""
        res = await _handle_one(
            handler,
            [{"action": "x", "foo": 1, "exclude_when": "bad(("}],
            {"flag": True},
        )

        definition = _definition_of(res)
        assert [a["action"] for a in definition] == ["x"]

    async def test_exclude_when_key_stripped_from_output(self, handler):
        """The exclude_when key is removed from the action copy in the output definition."""
        res = await _handle_one(
            handler,
            [{"action": "x", "foo": 1, "exclude_when": "noflag"}],
            {"noflag": False},
        )

        definition = _definition_of(res)
        assert definition == [{"action": "x", "foo": 1}]


class TestHandle:
    """Characterization of the full handle path: accumulation, DefinitionAdapter, and CompletedResult shaping."""

    @pytest.fixture
    def handler(self):
        return InputToActionsHandler()

    async def test_single_item_returns_data_with_definition_id_and_definition(self, handler):
        """A successful item yields Data with a checksum-shaped definition_id and the resolved definition."""
        config = InputToActionsConfig(actions=[{"action": "getfromjson", "query": "{{q}}"}])
        res = await handler.handle(config, [{"q": "a.b", "extra": 1}])

        match res:
            case CompletedWith.Data(data=[item]):
                definition_id = item["definition_id"]
                assert isinstance(definition_id, str)
                assert definition_id  # non-empty
                # Checksum form: 8-char Crockford id + 1 checksum char, verifiable via from_value_with_checksum
                assert DefinitionIdValue.from_value_with_checksum(definition_id) is not None
                assert item["definition"] == [{"action": "getfromjson", "query": "a.b"}]
            case _:
                pytest.fail(f"Expected Data with one item, got {res}")

    async def test_multiple_items_preserve_order(self, handler):
        """Output items appear in the same order as the input items."""
        config = InputToActionsConfig(actions=[{"action": "x", "v": "{{v}}"}])
        res = await handler.handle(config, [{"v": "first"}, {"v": "second"}])

        match res:
            case CompletedWith.Data(data=[first, second]):
                assert first["definition"][0]["v"] == "first"
                assert second["definition"][0]["v"] == "second"
            case _:
                pytest.fail(f"Expected Data with two items, got {res}")

    async def test_empty_actions_config_errors_with_steps_missing(self, handler):
        """An empty actions list (built directly, bypassing from_dict's non-empty check) fails in DefinitionAdapter with StepsMissing()."""
        config = InputToActionsConfig(actions=[])
        res = await handler.handle(config, [{"a": 1}])

        match res:
            case CompletedWith.Error(message=msg):
                assert "StepsMissing()" in msg
            case _:
                pytest.fail(f"Expected Error, got {res}")

    async def test_definition_adapter_error_renders_list_repr(self, handler):
        """A DefinitionAdapter ValueErr-list error appears as its str(list) repr in the message."""
        res = await _handle_one(handler, [{"action": "x"}], {"a": 1})

        match res:
            case CompletedWith.Error(message=msg):
                # str(list[ValueErr]) nested-repr quirk: the list repr is embedded in the message
                assert "ValueMissing" in msg
                assert "input_data" in msg
            case _:
                pytest.fail(f"Expected Error, got {res}")

    async def test_multi_item_errors_accumulate_in_tuple(self, handler):
        """Errors from multiple failing items accumulate into one tuple-repr message."""
        config = InputToActionsConfig(actions=[{"action": "x"}])
        res = await handler.handle(config, [{"a": 1}, {"b": 2}])

        match res:
            case CompletedWith.Error(message=msg):
                assert msg.count("ValueMissing") == 2
            case _:
                pytest.fail(f"Expected Error, got {res}")

    async def test_action_with_only_none_valued_key_fails_definition(self, handler):
        """Quirk: DefinitionAdapter drops None-valued keys from input_data, so an action whose
        only non-action key resolves to None fails with ValueMissing('input_data')."""
        res = await _handle_one(handler, [{"action": "x", "m": "{{missing}}"}], {})

        match res:
            case CompletedWith.Error(message=msg):
                assert "ValueMissing" in msg
                assert "input_data" in msg
            case _:
                pytest.fail(f"Expected Error, got {res}")

    async def test_empty_input_returns_no_data(self, handler):
        """H-2/D1 contract: empty input yields NoData (was Data([]) before the fix)."""
        config = InputToActionsConfig(actions=[{"action": "x", "foo": 1}])
        res = await handler.handle(config, [])

        match res:
            case CompletedWith.NoData():
                pass
            case _:
                pytest.fail(f"Expected NoData, got {res}")

    async def test_child_inputtoactions_action_template_fields_resolved(self, handler):
        """A child inputtoactions action's own template fields resolve against the input item."""
        res = await _handle_one(
            handler,
            [{"action": "inputtoactions", "query": "{{q}}", "limit": "{{n}}"}],
            {"q": "a.b", "n": 5},
        )

        definition = _definition_of(res)
        assert definition == [{"action": "inputtoactions", "query": "a.b", "limit": 5}]

    async def test_child_inputtoactions_action_nested_template_fields_resolved(self, handler):
        """Templates inside a child inputtoactions action's nested actions list are resolved by the recursive walk."""
        res = await _handle_one(
            handler,
            [{"action": "inputtoactions", "actions": [{"action": "getfromjson", "query": "{{q}}"}]}],
            {"q": "a.b"},
        )

        definition = _definition_of(res)
        assert definition == [
            {"action": "inputtoactions", "actions": [{"action": "getfromjson", "query": "a.b"}]}
        ]
