from collections.abc import Callable, Coroutine
from dataclasses import dataclass
import os
from typing import Any

from expression import Result

from infrastructure.persistence.filesystem.filewithversion import FileWithVersion
from shared.customtypes import IdValue
from shared.infrastructure.serialization.json import JsonSerializer
from shared.infrastructure.storage.repository import StorageError
from shared.utils.exceptiondecorators import async_ex_to_error_result
from shared.utils.parse import NonEmptyStr, parse_dict_field
from shared.utils.result import apply
from shared.validation import ValueError as ValueErr

type ItemType = ViberChannel
type DtoItemType = dict[str, str]

# Type alias for the function that resolves a viber channel by its id.
# It returns Result[ViberChannel | None, Any]: Ok(channel) when found,
# Ok(None) when the channel is absent from the store, and Error(err) for
# unexpected storage errors (exceptions are converted by the decorator).
# The function is expected to be a closure that captures its own state
# (e.g., the store instance).
type GetViberChannelFunc = Callable[[ViberChannelIdValue], Coroutine[Any, Any, Result[ViberChannel | None, Any]]]

class ViberChannelIdValue(IdValue):
    '''Viber channel id'''

@dataclass(frozen=True)
class ViberChannel:
    auth_token: NonEmptyStr
    from_: NonEmptyStr

    @staticmethod
    def to_dict(data: "ViberChannel") -> dict[str, str]:
        return {
            "auth_token": str(data.auth_token),
            "from": str(data.from_)
        }
    
    @staticmethod
    def from_dict(raw_data: dict[str, str]) -> Result["ViberChannel", tuple[ValueErr, ...]]:
        auth_token_res = parse_dict_field(raw_data, "auth_token", NonEmptyStr.parse)
        from_res = parse_dict_field(raw_data, "from", NonEmptyStr.parse)
        return apply(ViberChannel, lambda errs: errs, auth_token_res, from_res)

class ViberChannelsStore:
    def __init__(self, root_folder: str):
        folder_path = os.path.join(root_folder, "SendToViberChannelStorage")
        file_repo_with_ver = FileWithVersion[ViberChannelIdValue, ItemType, DtoItemType](
            "ViberChannels",
            ViberChannel.to_dict,
            ViberChannel.from_dict,
            JsonSerializer[DtoItemType](),
            "json",
            folder_path
        )
        self._file_repo_with_ver = file_repo_with_ver
    
    async def get(self, id: ViberChannelIdValue):
        opt_item_with_ver = await self._file_repo_with_ver.get(id)
        match opt_item_with_ver:
            case _, item:
                return item
            case _:
                return None

def make_get_viber_channel_func(store: ViberChannelsStore) -> GetViberChannelFunc:
    """
    Adapt a ViberChannelsStore into a GetViberChannelFunc resolver.

    Wraps store.get into a Result-returning callable: unexpected exceptions
    raised by the store are converted to StorageError via the decorator.
    """
    @async_ex_to_error_result(StorageError.from_exception)
    async def get_viber_channel(id: ViberChannelIdValue) -> Result[ViberChannel | None, StorageError]:
        channel = await store.get(id)
        return Result.Ok(channel)
    return get_viber_channel
