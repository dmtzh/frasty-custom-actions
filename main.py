# import asyncio

from collections.abc import Callable

from actions.applyregex import ApplyRegexHandler
from actions.contenttojson import ContentToJsonHandler
from actions.filterjsonresponse import FilterJsonResponseHandler
from actions.filtersuccessresponse import FilterSuccessResponseHandler
from actions.filterhtmlresponse import FilterHtmlResponseHandler
from actions.filternewdata.handler import FilterNewDataHandler
from actions.getcontentfromhtml import GetContentFromHtmlHandler
from actions.getfromjson.handler import GetFromJsonHandler
from actions.normalizetext import NormalizeTextHandler
from actions.getlinksfromhtml import GetLinksFromHtmlHandler
from actions.inputtoactions.handler import InputToActionsHandler
from actions.rendertemplate import RenderTemplateHandler
from actions.requesturl import RequestUrlHandler
from actions.sendtoviberchannel.handler import SendToViberChannelHandler
from actions.waitbeforeprocess import WaitBeforeProcessHandler

from conditionaldecorator import ConditionalDecorator
from config import action_handler, app, get_viber_channel, previous_data_storage, run_action, viber_api_config
from customactionhandler import RegistrableCustomActionHandler
from customactionregistrationhandler import create_custom_action_registration_handler
from infrastructure.aiohttpproxy import create_aiohttp_proxy
from infrastructure.jmespathproxy import jmespath_input_resolver

def _create_registration_handler():
    registration_handler = create_custom_action_registration_handler(run_action, action_handler)
    def register_custom_action(custom_action: RegistrableCustomActionHandler, decorators: list[Callable[[RegistrableCustomActionHandler], RegistrableCustomActionHandler]] = [ConditionalDecorator]):
        return registration_handler(custom_action, decorators)
    return register_custom_action
register_custom_action = _create_registration_handler()
register_custom_action(RequestUrlHandler(creator=create_aiohttp_proxy))
register_custom_action(FilterSuccessResponseHandler())
register_custom_action(FilterHtmlResponseHandler())
register_custom_action(GetContentFromHtmlHandler())
register_custom_action(GetLinksFromHtmlHandler())
register_custom_action(FilterNewDataHandler(previous_data_storage))
register_custom_action(SendToViberChannelHandler(viber_api_config, get_viber_channel))
register_custom_action(FilterJsonResponseHandler())
register_custom_action(ContentToJsonHandler())
register_custom_action(GetFromJsonHandler())
register_custom_action(ApplyRegexHandler())
register_custom_action(NormalizeTextHandler())
register_custom_action(WaitBeforeProcessHandler())
register_custom_action(InputToActionsHandler(jmespath_input_resolver), decorators = [])
register_custom_action(RenderTemplateHandler())

# asyncio.run(app.run())