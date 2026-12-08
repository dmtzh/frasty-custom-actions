from dataclasses import dataclass
from typing import Any, Optional

from expression import Result

from shared.utils.parse import NonEmptyStr, parse_dict_field
from shared.utils.result import apply3
from shared.validation import ValueError as ValueErr

from ..requesturl import HttpMethod, Url

from .viberchannelsstore import ViberChannelIdValue

# DEC-1: flat config without a discriminator -> static from_dict() on a single
# frozen dataclass (no parse_*_config module function needed).
@dataclass(frozen=True)
class SendToViberChannelConfig:
    channel_id: ViberChannelIdValue
    title: NonEmptyStr
    content_field_name: NonEmptyStr | None

    @staticmethod
    def from_dict(data: dict[str, Any]) -> Result['SendToViberChannelConfig', tuple[ValueErr, ...]]:
        def validate_channel_id() -> Result[ViberChannelIdValue, ValueErr]:
            return parse_dict_field(data, "channel_id", ViberChannelIdValue.from_value_with_checksum)

        def validate_title() -> Result[NonEmptyStr, ValueErr]:
            return parse_dict_field(data, "title", NonEmptyStr.parse)

        def validate_content_field_name() -> Result[NonEmptyStr | None, ValueErr]:
            if "content_field_name" not in data:
                return Result.Ok(None)
            return parse_dict_field(data, "content_field_name", NonEmptyStr.parse)

        channel_id_res = validate_channel_id()
        title_res = validate_title()
        content_field_name_res = validate_content_field_name()
        config_res = apply3(SendToViberChannelConfig, lambda errs: errs, channel_id_res, title_res, content_field_name_res)
        return config_res

@dataclass(frozen=True)
class ViberApiConfig:
    url: Url
    http_method: HttpMethod

    @staticmethod
    def parse(url: str, http_method: str) -> Optional["ViberApiConfig"]:
        opt_url = Url.parse(url)
        opt_http_method = HttpMethod.parse(http_method)
        if opt_url is None or opt_http_method is None:
            return None
        return ViberApiConfig(opt_url, opt_http_method)