"""Characterization tests for GetContentFromHtmlHandler handle/validate_input.

These tests pin the CURRENT behavior of actions/getcontentfromhtml.py
(including known quirks) so the Phase-2 refactor can be verified without
modifying them. Tests H6 (None content) and H7 (non-str content) use
structural/conditional assertions because the refactor intentionally changes
those two behaviors (DES-2: None -> pass-through, non-str -> ValueInvalid).
"""

import pytest

from actions.getcontentfromhtml import GetContentFromHtmlHandler
from shared.completedresult import CompletedWith


@pytest.fixture
def handler():
    return GetContentFromHtmlHandler()


async def validate_and_handle(handler, raw_config, dto_list):
    """Run the full validate_config -> validate_input -> handle pipeline."""
    config_result = handler.validate_config(raw_config)
    assert config_result.is_ok(), config_result.error
    validated_input = handler.validate_input(config_result.ok, dto_list)
    assert validated_input.is_ok(), validated_input.error
    return await handler.handle(config_result.ok, validated_input.ok)


class TestGetContentFromHtmlHandle:
    """Tests for GetContentFromHtmlHandler business logic."""

    async def test_single_match_overwrites_content_and_preserves_other_keys(self, handler):
        """H1: a single css match overwrites the 'content' key (with the matched element's outer HTML) and preserves other keys."""
        result = await validate_and_handle(
            handler, {"selectors": [{"css": "h1"}]}, [{"content": "<div><h1>A</h1></div><p>x</p>", "id": 1}]
        )

        assert isinstance(result, CompletedWith.Data)
        assert result.data == [{"content": "<h1>A</h1>", "id": 1}]

    async def test_multiple_matches_produce_one_dto_per_match(self, handler):
        """H2: multiple css matches produce one output dto per match (matched element's outer HTML)."""
        result = await validate_and_handle(handler, {"selectors": [{"css": "h1"}]}, [{"content": "<h1>A</h1><h1>B</h1>", "id": 1}])

        assert isinstance(result, CompletedWith.Data)
        assert result.data == [{"content": "<h1>A</h1>", "id": 1}, {"content": "<h1>B</h1>", "id": 1}]

    async def test_no_match_with_default_value_substitutes(self, handler):
        """H3: no match + default_value substitutes the default under output_name."""
        result = await validate_and_handle(
            handler, {"selectors": [{"css": "h2", "default_value": "none"}]}, [{"content": "<h1>A</h1>", "id": 1}]
        )

        assert isinstance(result, CompletedWith.Data)
        assert result.data == [{"content": "none", "id": 1}]

    async def test_no_match_without_default_returns_nodata(self, handler):
        """H4: no match without default_value returns NoData."""
        result = await validate_and_handle(handler, {"selectors": [{"css": "h2"}]}, [{"content": "<h1>A</h1>", "id": 1}])

        assert isinstance(result, CompletedWith.NoData)

    async def test_no_match_with_return_empty_result_returns_empty_data(self, handler):
        """H4: no match without default but return_empty_result=true returns Data([])."""
        result = await validate_and_handle(
            handler, {"selectors": [{"css": "h2"}], "return_empty_result": "true"}, [{"content": "<h1>A</h1>", "id": 1}]
        )

        assert isinstance(result, CompletedWith.Data)
        assert result.data == []

    async def test_dto_without_content_key_passes_through(self, handler):
        """H5 quirk: a dto without a 'content' key passes through unchanged (no extraction, no default)."""
        result = await validate_and_handle(
            handler, {"selectors": [{"css": "h2", "default_value": "x"}]}, [{"id": 1}]
        )

        assert isinstance(result, CompletedWith.Data)
        assert result.data == [{"id": 1}]

    async def test_empty_string_content_takes_no_match_path(self, handler):
        """H6 quirk: content='' goes through the selector (empty document -> no match), not pass-through."""
        no_default_result = await validate_and_handle(handler, {"selectors": [{"css": "h1"}]}, [{"content": "", "id": 1}])
        assert isinstance(no_default_result, CompletedWith.NoData)

        with_default_result = await validate_and_handle(
            handler, {"selectors": [{"css": "h1", "default_value": "d"}]}, [{"content": "", "id": 1}]
        )
        assert isinstance(with_default_result, CompletedWith.Data)
        assert with_default_result.data == [{"content": "d", "id": 1}]

    async def test_none_content_yields_completed_result_without_crash(self, handler):
        """H6 quirk (structural): content=None must not crash and must yield a CompletedResult.

        Pre-refactor: None reaches parsel and yields CompletedWith.Error
        ("Selector needs text, body, or root arguments"). Post-refactor (DES-2):
        None is treated as absent (AbsentOrNone) and the dto passes through as
        Data([input]). This test stays green across both behaviors.
        """
        result = await validate_and_handle(handler, {"selectors": [{"css": "h1"}]}, [{"content": None, "id": 1}])

        assert isinstance(result, (CompletedWith.Data, CompletedWith.NoData, CompletedWith.Error))

    async def test_non_string_content_yields_error_without_crash(self, handler):
        """H7 quirk (structural): non-str content yields an error, never a crash or silent pass-through.

        Pre-refactor: an int reaches parsel and yields CompletedWith.Error
        (accidental lxml TypeError text). Post-refactor (DES-2): validate_input
        rejects it with a formatted ValueInvalid error. This test stays green
        across both behaviors.
        """
        config_result = handler.validate_config({"selectors": [{"css": "h1"}]})
        assert config_result.is_ok()
        validated_input = handler.validate_input(config_result.ok, [{"content": 5, "id": 1}])

        if validated_input.is_ok():
            result = await handler.handle(config_result.ok, validated_input.ok)
            assert isinstance(result, CompletedWith.Error)
        else:
            assert isinstance(validated_input.error, str)

    async def test_chained_selectors_reread_original_content_key(self, handler):
        """H8 quirk: with a non-default output_name, the second selector re-reads the ORIGINAL 'content' key."""
        result = await validate_and_handle(
            handler,
            {"selectors": [{"css": "h1", "output_name": "title"}, {"css": "p"}]},
            [{"content": "<h1>A</h1><p>B</p>", "id": 1}],
        )

        assert isinstance(result, CompletedWith.Data)
        assert result.data == [{"content": "<p>B</p>", "id": 1, "title": "<h1>A</h1>"}]

    async def test_chained_selectors_with_default_output_name_receive_first_matches(self, handler):
        """H9: with default output_name, the second selector receives the first selector's extracted content."""
        result = await validate_and_handle(
            handler, {"selectors": [{"css": "h1"}, {"css": "p"}]}, [{"content": "<h1>A</h1><p>B</p>", "id": 1}]
        )

        # First selector extracts 'A' into 'content'; second selector finds no <p> in 'A' and has no default.
        assert isinstance(result, CompletedWith.NoData)

    async def test_empty_input_list_returns_nodata(self, handler):
        """H10: an empty input list returns NoData."""
        result = await validate_and_handle(handler, {"selectors": [{"css": "h1"}]}, [])

        assert isinstance(result, CompletedWith.NoData)

    async def test_empty_input_list_with_return_empty_result_returns_empty_data(self, handler):
        """H10: an empty input list with return_empty_result=true returns Data([])."""
        result = await validate_and_handle(
            handler, {"selectors": [{"css": "h1"}], "return_empty_result": "yes"}, []
        )

        assert isinstance(result, CompletedWith.Data)
        assert result.data == []

    async def test_validate_input_is_pass_through(self, handler):
        """H11: validate_input passes the dto list through as Ok."""
        config_result = handler.validate_config({"selectors": [{"css": "h1"}]})
        assert config_result.is_ok()
        dto_list = [{"content": "<h1>A</h1>", "id": 1}]

        validated = handler.validate_input(config_result.ok, dto_list)

        assert validated.is_ok()
        assert len(validated.ok) == 1
        assert validated.ok[0].data == dto_list[0]
        assert validated.ok[0].content == "<h1>A</h1>"

    async def test_regex_with_capture_group_extracts_group(self, handler):
        """H12: a regex with one capture group extracts the group (parsel .re() findall semantics)."""
        result = await validate_and_handle(
            handler, {"selectors": [{"regex": r"<h1>(.*?)</h1>"}]}, [{"content": "<h1>A</h1><h1>B</h1>", "id": 1}]
        )

        assert isinstance(result, CompletedWith.Data)
        assert result.data == [{"content": "A", "id": 1}, {"content": "B", "id": 1}]

    async def test_multi_group_regex_flattens_groups_and_chains(self, handler):
        """H15: parsel .re() FLATTENS multiple capture groups into a flat list of strings
        (stdlib re.findall would return [('A', 'B')]), so no tuple content ever arises
        between chained selectors. The second selector receives each flat string; lxml
        wraps the bare text 'A'/'B' in a <p> element, so css('p') matches the wrapped
        fragment (parsel 1.10.0 / lxml 6.0.2 behavior — pinned here)."""
        result = await validate_and_handle(
            handler,
            {"selectors": [{"regex": r"<h1>(.*?)</h1><h2>(.*?)</h2>", "output_name": "content"}, {"css": "p"}]},
            [{"content": "<h1>A</h1><h2>B</h2><p>x</p>", "id": 1}],
        )

        assert isinstance(result, CompletedWith.Data)
        assert result.data == [{"content": "<p>A</p>", "id": 1}, {"content": "<p>B</p>", "id": 1}]

    async def test_invalid_css_query_yields_error(self, handler):
        """H13: an invalid css query yields CompletedWith.Error (parsel SelectorSyntaxError)."""
        result = await validate_and_handle(handler, {"selectors": [{"css": "css(("}]}, [{"content": "<h1>A</h1>", "id": 1}])

        assert isinstance(result, CompletedWith.Error)

    async def test_error_message_has_error_dataclass_string_shape(self, handler):
        """H14: processing exceptions stay plain Error (DES-2 channel) and are located with the
        element index baked into the message: str() of the 1-tuple of frozen Error dataclasses,
        \"(Error(message='input_data[0]: ...'),)\". The inner parsel message text is
        library-version-dependent, so assertions are structural."""
        result = await validate_and_handle(handler, {"selectors": [{"css": "css(("}]}, [{"content": "<h1>A</h1>", "id": 1}])

        assert isinstance(result, CompletedWith.Error)
        assert result.message.startswith("(Error(message=")
        assert "input_data[0]:" in result.message
        assert result.message.endswith("),)")

    async def test_chained_selector_with_empty_extraction_drops_dto(self, handler):
        """An empty-string extraction in a chained selector is processed as an empty document
        by the next selector -> no match -> no default -> dto dropped (NoData).
        Regression pin for the falsy-`or` bug (review finding F2): the intermediate re-wrap
        used `ContentStr.parse(...) or AbsentOrNone()`, which collapsed "" into AbsentOrNone
        and skipped the remaining selectors; fixed in the follow-up squash."""
        result = await validate_and_handle(
            handler,
            {"selectors": [{"regex": r"<h1>(.*?)</h1>", "output_name": "content"}, {"css": "p"}]},
            [{"content": "<h1></h1><p>x</p>", "id": 1}],
        )

        assert isinstance(result, CompletedWith.NoData)
