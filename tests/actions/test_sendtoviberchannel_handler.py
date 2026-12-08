from actions.sendtoviberchannel.config import SendToViberChannelConfig, ViberApiConfig
from actions.sendtoviberchannel.handler import (
    SendToViberChannelHandler,
    SendToViberChannelItem,
    ViberTextMessage,
    update_message_status,
)
from actions.sendtoviberchannel.viberchannelsstore import (
    ViberChannel,
    ViberChannelIdValue,
    ViberChannelsStore,
    make_get_viber_channel_func,
)
from expression import Result
from shared.infrastructure.storage.repository import NotFoundError, StorageError
from shared.pipeline.actionhandler import DataDto
from shared.utils.parse import NonEmptyStr

_SEND_TO_VIBER_CHANNEL_KEY = "send_to_viber_channel"


def make_config(content_field_name: str | None = "content") -> SendToViberChannelConfig:
    return SendToViberChannelConfig(
        channel_id=ViberChannelIdValue.new_id(),
        title=NonEmptyStr("News"),
        content_field_name=NonEmptyStr(content_field_name) if content_field_name is not None else None,
    )


def make_handler() -> SendToViberChannelHandler:
    viber_api_config = ViberApiConfig.parse("http://viber", "POST")
    assert viber_api_config is not None
    async def get_viber_channel(channel_id: ViberChannelIdValue):
        return Result.Ok(None)
    return SendToViberChannelHandler(viber_api_config, get_viber_channel)


def make_channel() -> ViberChannel:
    return ViberChannel(auth_token=NonEmptyStr("token"), from_=NonEmptyStr("sender"))


class FakeViberChannelsStore(ViberChannelsStore):
    """Minimal stand-in for ViberChannelsStore.get used by the resolver factory tests."""

    def __init__(self, channel: ViberChannel | None = None, raise_on_get: bool = False):
        self._channel = channel
        self._raise_on_get = raise_on_get

    async def get(self, id: ViberChannelIdValue):
        if self._raise_on_get:
            raise RuntimeError("storage failure")
        return self._channel


class TestViberTextMessage:
    """Tests for the ViberTextMessage.from_dict pure helper."""

    def test_joins_key_value_pairs_with_title(self):
        """Should build '{title} {key} {value}, ...' text from the message dict."""
        message = ViberTextMessage.from_dict("News", {"a": 1, "b": "two"})

        assert message.text == "News a 1, b two"

    def test_excludes_status_key(self):
        """Should exclude the send_to_viber_channel status key from the text."""
        message = ViberTextMessage.from_dict("News", {"a": 1, _SEND_TO_VIBER_CHANNEL_KEY: {"ch": "Success"}})

        assert message.text == "News a 1"


class TestUpdateMessageStatus:
    """Tests for the update_message_status pure helper."""

    def test_immutable_merge_with_success_status(self):
        """Should return a new dict with 'Success' status keyed by channel checksum id."""
        channel_id = ViberChannelIdValue.new_id()
        msg = {"a": 1}

        updated = update_message_status(msg, channel_id, Result.Ok(None))

        assert msg == {"a": 1}
        assert updated == {"a": 1, _SEND_TO_VIBER_CHANNEL_KEY: {channel_id.to_value_with_checksum(): "Success"}}

    def test_error_status_stringified(self):
        """Should store the stringified error when the send result is an error."""
        channel_id = ViberChannelIdValue.new_id()

        updated = update_message_status({}, channel_id, Result.Error("boom"))

        assert updated[_SEND_TO_VIBER_CHANNEL_KEY] == {channel_id.to_value_with_checksum(): "boom"}

    def test_preserves_pre_existing_status_entries(self):
        """Should keep status entries of other channels when merging."""
        channel_id = ViberChannelIdValue.new_id()
        other_key = ViberChannelIdValue.new_id().to_value_with_checksum()
        msg = {_SEND_TO_VIBER_CHANNEL_KEY: {other_key: "Success"}}

        updated = update_message_status(msg, channel_id, Result.Ok(None))

        assert updated[_SEND_TO_VIBER_CHANNEL_KEY] == {
            other_key: "Success",
            channel_id.to_value_with_checksum(): "Success",
        }


class TestMakeGetViberChannelFunc:
    """Tests for the resolver factory (no HTTP involved)."""

    async def test_found_channel_returns_ok_channel(self):
        """Should return Ok(channel) when the store has the channel."""
        channel = make_channel()
        resolver = make_get_viber_channel_func(FakeViberChannelsStore(channel=channel))
        channel_id = ViberChannelIdValue.new_id()

        result = await resolver(channel_id)

        assert result.is_ok()
        assert result.ok == channel

    async def test_absent_channel_returns_ok_none(self):
        """Should return Ok(None) when the store has no channel for the id."""
        resolver = make_get_viber_channel_func(FakeViberChannelsStore(channel=None))

        result = await resolver(ViberChannelIdValue.new_id())

        assert result.is_ok()
        assert result.ok is None

    async def test_store_exception_converted_to_storage_error(self):
        """Should convert store exceptions into StorageError via the decorator."""
        resolver = make_get_viber_channel_func(FakeViberChannelsStore(raise_on_get=True))

        result = await resolver(ViberChannelIdValue.new_id())

        assert result.is_error()
        assert isinstance(result.error, StorageError)


class TestGetViberChannelAdaptation:
    """Tests for the constructor's None -> NotFoundError adaptation of the resolver."""

    def make_handler_with(self, resolver) -> SendToViberChannelHandler:
        viber_api_config = ViberApiConfig.parse("http://viber", "POST")
        assert viber_api_config is not None
        return SendToViberChannelHandler(viber_api_config, resolver)

    async def test_found_channel_passes_through(self):
        """Should pass Ok(channel) through unchanged."""
        channel = make_channel()
        handler = self.make_handler_with(lambda cid: _ok(channel))
        channel_id = ViberChannelIdValue.new_id()

        result = await handler._get_viber_channel(channel_id)

        assert result.is_ok()
        assert result.ok == channel

    async def test_absent_channel_becomes_not_found_error(self):
        """Should adapt Ok(None) into Error(NotFoundError) with the channel checksum in the message."""
        channel_id = ViberChannelIdValue.new_id()
        handler = self.make_handler_with(lambda cid: _ok(None))

        result = await handler._get_viber_channel(channel_id)

        assert result.is_error()
        assert isinstance(result.error, NotFoundError)
        assert result.error.message == f"Viber channel {channel_id.to_value_with_checksum()} not found"

    async def test_resolver_error_passes_through(self):
        """Should pass an Error result through unchanged."""
        storage_err = StorageError("boom")
        handler = self.make_handler_with(lambda cid: _err(storage_err))

        result = await handler._get_viber_channel(ViberChannelIdValue.new_id())

        assert result.is_error()
        assert result.error == storage_err


async def _ok(value):
    return Result.Ok(value)


async def _err(err):
    return Result.Error(err)


class TestSendToViberChannelValidateInput:
    """Tests for SendToViberChannelHandler.validate_input."""

    def test_no_content_field_name_wraps_every_dto(self):
        """Should wrap every dto into a record with content = whole dto."""
        config = make_config(content_field_name=None)
        dto_list: list[DataDto] = [{"a": 1}, {"b": 2}]

        result = make_handler().validate_input(config, dto_list)

        assert result.is_ok()
        items = result.ok
        assert len(items) == 2
        assert all(isinstance(item, SendToViberChannelItem) for item in items)
        assert items[0].content == {"a": 1}
        assert items[0].data == {"a": 1}
        assert items[1].content == {"b": 2}
        assert items[1].data == {"b": 2}

    def test_content_field_name_returns_records_with_field_value(self):
        """Should return Ok records whose content is the validated field value."""
        config = make_config(content_field_name="content")
        dto_list: list[DataDto] = [{"content": {"a": 1}}, {"content": {"b": 2}}]

        result = make_handler().validate_input(config, dto_list)

        assert result.is_ok()
        items = result.ok
        assert items[0].content == {"a": 1}
        assert items[0].data == {"content": {"a": 1}}
        assert items[1].content == {"b": 2}
        assert items[1].data == {"content": {"b": 2}}

    def test_missing_key_returns_indexed_error(self):
        """Should report a missing content field with the input_data index prefix."""
        config = make_config(content_field_name="content")
        dto_list: list[DataDto] = [{"content": {"a": 1}}, {"other": 2}]

        result = make_handler().validate_input(config, dto_list)

        assert result.is_error()
        assert "input_data[1].content" in result.error

    def test_non_dict_value_returns_invalid_error(self):
        """Should report ValueInvalid formatted text for a non-dict content value."""
        config = make_config(content_field_name="content")
        dto_list: list[DataDto] = [{"content": "not-a-dict"}]

        result = make_handler().validate_input(config, dto_list)

        assert result.is_error()
        assert "'input_data[0].content' value 'not-a-dict' is invalid" == result.error

    def test_empty_dto_list_fails_fast(self):
        """Should fail fast with 'input data is missing' on empty input."""
        config = make_config()

        result = make_handler().validate_input(config, [])

        assert result.is_error()
        assert result.error == "input data is missing"