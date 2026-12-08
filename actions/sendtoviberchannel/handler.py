import asyncio
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
import functools
from typing import Any

import aiohttp
from expression import Option, Result

from shared.action import ActionName
from shared.completedresult import CompletedResult, CompletedWith
from shared.customtypes import Error
from shared.infrastructure.storage.repository import NotFoundError, StorageError
from shared.pipeline.actionhandler import DataDto
from shared.utils.asyncresult import AsyncResult, async_result, coroutine_result
from shared.utils.exceptiondecorators import async_ex_to_error_result
from shared.utils.parse import NonEmptyStr
from shared.utils.result import traverse_accumulating_with_index
from shared.validation import format_value_errors, ValueError as ValueErr, ValueInvalid, ValueMissing, with_prefix

from customactionhandler import CustomActionHandler

from .config import SendToViberChannelConfig, ViberApiConfig
from .viberchannelsstore import GetViberChannelFunc, ViberChannel, ViberChannelIdValue

# Type alias for the adapted resolver the workflow receives. The handler wraps
# GetViberChannelFunc and converts Ok(None) into Error(NotFoundError), so the Ok
# value is always a ViberChannel (never None).
type AdaptedGetViberChannelFunc = Callable[[ViberChannelIdValue], Coroutine[Any, Any, Result[ViberChannel, NotFoundError | StorageError]]]

@dataclass(frozen=True)
class SendToViberChannelItem:
    """
    Validated input record: pairs the content to send with the whole DataDto.

    content is the whole dto when content_field_name is None, otherwise the
    validated field value (always a dict). data is the original dto, used for
    status enrichment.
    """
    content: dict[str, Any]
    data: DataDto

_SEND_TO_VIBER_CHANNEL_KEY = "send_to_viber_channel"
@dataclass(frozen=True)
class ViberTextMessage:
    text: str
    @staticmethod
    def from_dict(title: str, message: dict):
        msg = ", ".join(f"{key} {value}" for key, value in message.items() if key != _SEND_TO_VIBER_CHANNEL_KEY)
        msg_with_title = f"{title} {msg}"
        return ViberTextMessage(msg_with_title)

def update_message_status(msg: dict, channel_id: ViberChannelIdValue, send_res: Result) -> dict:
    """
    Immutable enrichment: creates a new dict with updated status.
    Does not modify the original msg.
    """
    status_msg = send_res.map(lambda _: "Success").default_with(str)
    channel_id_str = channel_id.to_value_with_checksum()
    
    # Get existing status dict or create new one
    existing_status = msg.get(_SEND_TO_VIBER_CHANNEL_KEY, {})
    
    # Create new status dict with updated channel status
    new_status = existing_status | {channel_id_str: status_msg}
    
    # Return new dict with updated status (immutable merge)
    return msg | {_SEND_TO_VIBER_CHANNEL_KEY: new_status}

class ViberChannelUnexpectedError(Error):
    '''Unexpected error in viber channel'''

@async_result
@async_ex_to_error_result(ViberChannelUnexpectedError.from_exception)
async def _send_to_viber_channel(viber_api_config: ViberApiConfig, channel: ViberChannel, config: SendToViberChannelConfig, input: list[SendToViberChannelItem]):
    @async_ex_to_error_result(ViberChannelUnexpectedError.from_exception)
    async def send_text_message(session: aiohttp.ClientSession, timeout: aiohttp.ClientTimeout, message: ViberTextMessage) -> Result[None, ViberChannelUnexpectedError]:
        request_json = {
            "text": message.text,
            "auth_token": channel.auth_token,
            "from": channel.from_,
            "type": "text"
        }
        async with session.request(method=viber_api_config.http_method, url=viber_api_config.url.value, json=request_json, timeout=timeout) as response:
            json = await response.json()
            match json["status"]:
                case 0:
                    return Result.Ok(None)
                case failed_status_num:
                    return Result.Error(ViberChannelUnexpectedError(f"Send failed with error {json["status_message"]} ({failed_status_num})"))
    tasks = []
    async with aiohttp.ClientSession() as session:
        timeout_15_seconds = aiohttp.ClientTimeout(total=15)
        for item in input:
            viber_text_msg = ViberTextMessage.from_dict(config.title, item.content)
            task = send_text_message(session, timeout_15_seconds, viber_text_msg)
            tasks.append(task)
        results = await asyncio.gather(*tasks)
        # Immutable enrichment: create new list with enriched messages
        enriched_messages = [
            update_message_status(item.data, config.channel_id, send_res)
            for item, send_res in zip(input, results)
        ]
        return enriched_messages

@coroutine_result[NotFoundError | StorageError | ViberChannelUnexpectedError]()
async def _send_to_viber_channel_workflow(viber_api_config: ViberApiConfig, get_viber_channel: AdaptedGetViberChannelFunc, config: SendToViberChannelConfig, input: list[SendToViberChannelItem]):
    # The injected resolver returns a plain Result; unwrap it via AsyncResult so that
    # Error short-circuits the workflow (H-1 await semantics).
    channel_res = await get_viber_channel(config.channel_id)
    viber_channel = await AsyncResult.from_result(channel_res)
    processed_messages = await _send_to_viber_channel(viber_api_config, viber_channel, config, input)
    return processed_messages

class SendToViberChannelHandler(CustomActionHandler[SendToViberChannelConfig, list[SendToViberChannelItem]]):
    def __init__(self, viber_api_config: ViberApiConfig, get_viber_channel: GetViberChannelFunc):
        self._viber_api_config = viber_api_config
        async def _get_viber_channel(channel_id: ViberChannelIdValue):
            channel_res = await get_viber_channel(channel_id)
            opt_channel_res = channel_res.map(Option.of_optional)
            return opt_channel_res.bind(lambda opt_channel: Result.of_option(opt_channel, NotFoundError(f"Viber channel {channel_id.to_value_with_checksum()} not found")))
        self._get_viber_channel = _get_viber_channel
    
    @property
    def action_name(self) -> ActionName:
        return ActionName("sendtoviberchannel")
    
    def validate_config(self, raw_config: dict[str, Any]) -> Result[SendToViberChannelConfig, Any]:
        return SendToViberChannelConfig.from_dict(raw_config).map_error(format_value_errors)

    def validate_input(self, config: SendToViberChannelConfig, dto_list: list[DataDto]) -> Result[list[SendToViberChannelItem], Any]:
        if not dto_list:
            return Result.Error("input data is missing")

        def validate_content_field(content_field_name: NonEmptyStr, dto: DataDto) -> Result[dict, ValueErr]:
            if content_field_name not in dto:
                return Result.Error(ValueMissing(content_field_name))
            val = dto[content_field_name]
            if not isinstance(val, dict):
                return Result.Error(ValueInvalid(content_field_name, val))
            return Result.Ok(val)
        match config.content_field_name:
            case None:
                return Result.Ok([SendToViberChannelItem(content=dto, data=dto) for dto in dto_list])
            case content_field_name:
                def prefixed_validator(idx: int, dto: DataDto):
                    return validate_content_field(content_field_name, dto)\
                        .map(lambda content: SendToViberChannelItem(content=content, data=dto))\
                        .map_error(lambda err: tuple([err]))\
                        .map_error(functools.partial(with_prefix, f"input_data[{idx}]"))

                return traverse_accumulating_with_index(dto_list, prefixed_validator)\
                    .map_error(format_value_errors)
    
    async def handle(self, config: SendToViberChannelConfig, input: list[SendToViberChannelItem]) -> CompletedResult:
        def ok_to_completed_result(result_data: list[DataDto]):
            return CompletedWith.Data(result_data) if result_data else CompletedWith.NoData()
        def err_to_completed_result(err):
            err_msg = f"Failed to send messsages to viber channel {config.channel_id.to_value_with_checksum()}: {err}"
            return CompletedWith.Error(err_msg)
        
        send_to_viber_channel_res = await _send_to_viber_channel_workflow(self._viber_api_config, self._get_viber_channel, config, input)
        completed_result = send_to_viber_channel_res.map(ok_to_completed_result).default_with(err_to_completed_result)
        return completed_result