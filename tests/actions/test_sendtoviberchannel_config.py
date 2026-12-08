from expression import Result

from actions.sendtoviberchannel.config import SendToViberChannelConfig, ViberApiConfig
from actions.sendtoviberchannel.handler import SendToViberChannelHandler
from actions.sendtoviberchannel.viberchannelsstore import ViberChannelIdValue
from shared.validation import ValueInvalid, ValueMissing


def valid_channel_id_checksum() -> str:
    """Build a valid channel id value-with-checksum string."""
    return ViberChannelIdValue.new_id().to_value_with_checksum()


def make_handler() -> SendToViberChannelHandler:
    """Build a handler instance for validate_config tests (resolver is unused there)."""
    viber_api_config = ViberApiConfig.parse("http://viber", "POST")
    assert viber_api_config is not None
    async def get_viber_channel(channel_id: ViberChannelIdValue):
        return Result.Ok(None)
    return SendToViberChannelHandler(viber_api_config, get_viber_channel)


class TestSendToViberChannelConfigFromDict:
    """Tests for SendToViberChannelConfig.from_dict validation logic."""

    def test_valid_config_with_all_fields(self):
        """Should parse valid config with all fields present."""
        channel_id_checksum = valid_channel_id_checksum()
        data = {
            "channel_id": channel_id_checksum,
            "title": "News",
            "content_field_name": "content",
        }
        result = SendToViberChannelConfig.from_dict(data)

        assert result.is_ok()
        config = result.ok
        assert config.channel_id.to_value_with_checksum() == channel_id_checksum
        assert config.title == "News"
        assert config.content_field_name == "content"

    def test_valid_config_minimal(self):
        """Should parse valid config with only required fields (content_field_name defaults to None)."""
        channel_id_checksum = valid_channel_id_checksum()
        data = {
            "channel_id": channel_id_checksum,
            "title": "News",
        }
        result = SendToViberChannelConfig.from_dict(data)

        assert result.is_ok()
        config = result.ok
        assert config.channel_id.to_value_with_checksum() == channel_id_checksum
        assert config.title == "News"
        assert config.content_field_name is None

    def test_missing_channel_id(self):
        """Should return ValueMissing error when channel_id is absent."""
        data = {"title": "News"}
        result = SendToViberChannelConfig.from_dict(data)

        assert result.is_error()
        errors = result.error
        assert len(errors) == 1
        assert isinstance(errors[0], ValueMissing)
        assert errors[0].name == "channel_id"

    def test_invalid_channel_id_checksum(self):
        """Should return ValueInvalid error when channel_id fails the checksum."""
        data = {"channel_id": "not-a-valid-id", "title": "News"}
        result = SendToViberChannelConfig.from_dict(data)

        assert result.is_error()
        errors = result.error
        assert len(errors) == 1
        assert isinstance(errors[0], ValueInvalid)
        assert errors[0].name == "channel_id"
        assert errors[0].value == "not-a-valid-id"

    def test_empty_title(self):
        """Should return ValueInvalid error for empty title."""
        data = {"channel_id": valid_channel_id_checksum(), "title": ""}
        result = SendToViberChannelConfig.from_dict(data)

        assert result.is_error()
        errors = result.error
        assert len(errors) == 1
        assert isinstance(errors[0], ValueInvalid)
        assert errors[0].name == "title"

    def test_empty_content_field_name(self):
        """Should return ValueInvalid error for empty content_field_name."""
        data = {"channel_id": valid_channel_id_checksum(), "title": "News", "content_field_name": ""}
        result = SendToViberChannelConfig.from_dict(data)

        assert result.is_error()
        errors = result.error
        assert len(errors) == 1
        assert isinstance(errors[0], ValueInvalid)
        assert errors[0].name == "content_field_name"

    def test_accumulated_errors_formatted_by_handler(self):
        """Should accumulate multiple errors and format them via the handler's validate_config."""
        handler = make_handler()
        data = {"channel_id": "not-a-valid-id", "title": ""}
        result = handler.validate_config(data)

        assert result.is_error()
        err = result.error
        assert isinstance(err, str)
        assert "'channel_id' value 'not-a-valid-id' is invalid" in err
        assert "'title' value '' is invalid" in err