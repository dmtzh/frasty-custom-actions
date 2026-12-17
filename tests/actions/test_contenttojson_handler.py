import json
import pytest

from actions.contenttojson import ContentToJsonConfig, ContentToJsonHandler, ContentToJsonInput
from actions.getfromjson.config import GetFromJsonOperationConfig
from shared.action import ActionName
from shared.completedresult import CompletedWith
from shared.customtypes import Error


def operation_config(raw_operation: dict) -> GetFromJsonOperationConfig:
    """Build a validated GetFromJsonOperationConfig for test configs."""
    result = GetFromJsonOperationConfig.from_dict(raw_operation)
    assert result.is_ok(), f"test setup failed: {result.error}"
    return result.ok


def validated_input(handler: ContentToJsonHandler, config: ContentToJsonConfig, dto_list: list[dict]) -> list[ContentToJsonInput]:
    """Run validate_input and return the typed records handle consumes (test setup helper)."""
    result = handler.validate_input(config, dto_list)
    assert result.is_ok(), f"test setup failed: {result.error}"
    return result.ok


class TestContentToJsonHandlerValidateInput:
    """Characterization tests for ContentToJsonHandler.validate_input (plan P1, P2)."""

    @pytest.fixture
    def handler(self):
        return ContentToJsonHandler()

    @pytest.fixture
    def config(self):
        return ContentToJsonConfig(operations=None, return_empty_result=False)

    def test_empty_list_returns_raw_string_error(self, handler, config):
        """P1 quirk (pinned as-is, not endorsed): an empty input list is rejected with a
        plain str error, unlike other handlers that pass empty lists through."""
        result = handler.validate_input(config, [])

        assert result.is_error()
        assert result.error == "input data is missing"

    def test_valid_items_wrapped_into_records(self, handler, config):
        """Valid items should be wrapped into ContentToJsonInput records carrying the
        validated content string and the very same dict object (no copying)."""
        input_dto = {"content": "{}", "id": 1}
        validated_res = handler.validate_input(config, [input_dto])

        assert validated_res.is_ok()
        assert validated_res.ok == [ContentToJsonInput(content="{}", data=input_dto)]
        assert validated_res.ok[0].data is input_dto

    def test_missing_content_key_error(self, handler, config):
        """A dto without 'content' should yield an input_data[{idx}]-localized missing error."""
        result = handler.validate_input(config, [{"id": 1}])

        assert result.is_error()
        assert result.error == "'input_data[0].content' is missing"

    def test_non_string_content_error(self, handler, config):
        """A non-str 'content' value should yield an input_data[{idx}]-localized invalid error."""
        result = handler.validate_input(config, [{"content": 123}])

        assert result.is_error()
        assert result.error == "'input_data[0].content' value 123 is invalid"

    def test_empty_string_content_accepted(self, handler, config):
        """P2 quirk: empty string '' passes validation (the record field is plain str, not
        NonEmptyStr); the JSON parse failure only happens later, in handle."""
        input_dto = {"content": ""}
        result = handler.validate_input(config, [input_dto])

        assert result.is_ok()
        assert result.ok == [ContentToJsonInput(content="", data=input_dto)]

    def test_multiple_items_errors_accumulate_with_index(self, handler, config):
        """Errors from several bad items should accumulate with their own input_data[{idx}]
        prefixes, comma-joined, in item order."""
        input_list = [
            {"content": 123, "id": 1},
            {"id": 2},
        ]
        result = handler.validate_input(config, input_list)

        assert result.is_error()
        assert result.error == (
            "'input_data[0].content' value 123 is invalid, 'input_data[1].content' is missing"
        )


class TestContentToJsonHandlerHandle:
    """Characterization tests for ContentToJsonHandler.handle (plan P5-P7, P9; the former
    P3/P4 silent-discard quirk was replaced by atomic failure with localized errors)."""

    @pytest.fixture
    def handler(self):
        return ContentToJsonHandler()

    @pytest.fixture
    def config(self):
        return ContentToJsonConfig(operations=None, return_empty_result=False)

    # --- JSON parsing (P5, P6, P7) ---

    async def test_parses_json_object_content(self, handler, config):
        """A JSON object string in 'content' should be replaced by the parsed object."""
        input_list = validated_input(handler, config, [{"content": '{"a": 1}', "id": 1}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"id": 1, "content": {"a": 1}}]

    async def test_content_key_moved_to_end(self, handler, config):
        """P5 quirk (pinned as-is): 'content' is removed and re-appended, so the key
        moves to the end of the output dict."""
        input_list = validated_input(handler, config, [{"content": "{}", "a": 1}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Data
        assert list(result.data[0].keys()) == ["a", "content"]

    async def test_original_dtos_not_mutated(self, handler, config):
        """P6: the caller's input dicts must be untouched; output is a new dict."""
        input_dto = {"content": '{"a": 1}', "id": 1}
        input_list = validated_input(handler, config, [input_dto])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Data
        assert input_list[0].data is input_dto
        assert input_dto == {"content": '{"a": 1}', "id": 1}
        assert result.data[0] is not input_dto

    @pytest.mark.parametrize("raw_content,expected", [
        ("null", None),
        ("123", 123),
        ('"s"', "s"),
        ("[1, 2]", [1, 2]),
    ])
    async def test_parsed_scalars_and_null(self, handler, config, raw_content, expected):
        """P7: scalar/array/null JSON values all parse and replace 'content'."""
        input_list = validated_input(handler, config, [{"content": raw_content}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"content": expected}]

    async def test_operations_none_returns_data_even_for_single_item(self, handler, config):
        """With operations=None, a single successful item still yields CompletedWith.Data."""
        input_list = validated_input(handler, config, [{"content": "{}"}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"content": {}}]

    # --- Error channel (atomic failure, DES-2) ---

    async def test_all_items_invalid_json_returns_error(self, handler, config):
        """When every item fails json.loads, handle returns CompletedWith.Error with the
        codebase-convention str of the accumulated Error tuple (normalizetext/getcontentfromhtml
        format), each message localized with input_data[{idx}].content. The expected
        JSONDecodeError message is computed in-test to stay Python-version-agnostic
        (plan risk R5)."""
        try:
            json.loads("not json")
            pytest.fail("test setup: 'not json' should not parse")
        except json.JSONDecodeError as ex:
            expected_message = str((Error(message=f"input_data[0].content: {ex}"),))

        input_list = validated_input(handler, config, [{"content": "not json"}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Error
        assert result.message == expected_message
        assert result.message.startswith("(Error(message=")

    async def test_partial_failure_fails_atomically_with_localized_errors(self, handler, config):
        """Atomic failure (DES-2/ACC-1, replaces the former P3 silent-discard quirk):
        when some items fail json.loads, the whole handle fails with CompletedWith.Error;
        only the failed indices appear in the accumulated input_data[{idx}].content
        messages, the success index is absent, and no partial data is returned.
        Expected JSONDecodeError messages are computed in-test (plan risk R5)."""
        try:
            json.loads("not json")
            pytest.fail("test setup: 'not json' should not parse")
        except json.JSONDecodeError as ex_first:
            first_message = str(ex_first)
        try:
            json.loads("{oops")
            pytest.fail("test setup: '{oops' should not parse")
        except json.JSONDecodeError as ex_second:
            second_message = str(ex_second)
        expected_message = str((
            Error(message=f"input_data[0].content: {first_message}"),
            Error(message=f"input_data[2].content: {second_message}"),
        ))

        input_list = validated_input(handler, config, [
            {"content": "not json", "id": 1},
            {"content": "{}", "id": 2},
            {"content": "{oops", "id": 3},
        ])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Error
        assert result.message == expected_message
        assert "input_data[1]" not in result.message

    # --- Operations delegation (P9) ---

    async def test_with_operations_delegates_to_getfromjson(self, handler):
        """P9: with operations configured, handle builds a GetFromJsonConfig and
        delegates to GetFromJsonHandler; the query runs over the parsed content."""
        config = ContentToJsonConfig(
            operations=(operation_config({"query": "content.a", "output_name": "value"}),),
            return_empty_result=False,
        )
        input_list = validated_input(handler, config, [{"content": '{"a": 5}', "id": 1}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Data
        assert result.data == [{"id": 1, "content": {"a": 5}, "value": 5}]

    async def test_operations_filter_no_match_no_data(self, handler):
        """P9: a filter matching nothing with return_empty_result=False yields NoData
        (forwarded to getfromjson, which consumes the flag inline — plan risk R4).
        Note: jmespath requires raw literals for number comparisons."""
        config = ContentToJsonConfig(
            operations=(operation_config({"filter": "content.a > `100`"}),),
            return_empty_result=False,
        )
        input_list = validated_input(handler, config, [{"content": '{"a": 5}', "id": 1}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.NoData

    async def test_operations_filter_no_match_return_empty_result_true(self, handler):
        """P9/L1: the same no-match filter with return_empty_result=True yields Data([])."""
        config = ContentToJsonConfig(
            operations=(operation_config({"filter": "content.a > `100`"}),),
            return_empty_result=True,
        )
        input_list = validated_input(handler, config, [{"content": '{"a": 5}', "id": 1}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Data
        assert result.data == []

    async def test_operations_getfromjson_error_surfaces(self, handler):
        """P9: a getfromjson failure (malformed jmespath query) surfaces as
        CompletedWith.Error on the delegation error channel."""
        config = ContentToJsonConfig(
            operations=(operation_config({"query": "content.a["}),),
            return_empty_result=False,
        )
        input_list = validated_input(handler, config, [{"content": '{"a": 5}', "id": 1}])
        result = await handler.handle(config, input_list)

        assert type(result) is CompletedWith.Error
        assert result.message.startswith("Error(message=")


class TestContentToJsonHandlerActionName:
    """Registration contract: the action name must stay 'contenttojson' (main.py)."""

    def test_action_name(self):
        """action_name should be ActionName('contenttojson')."""
        handler = ContentToJsonHandler()

        assert handler.action_name == ActionName("contenttojson")