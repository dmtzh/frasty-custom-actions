from collections.abc import Callable
from typing import TypeVar

from shared.pipeline.actionhandler import ActionHandlerFactory, AsyncActionHandler, RunAsyncAction

from customactionhandler import RegistrableCustomActionHandler

TCfg = TypeVar("TCfg")
D = TypeVar("D")

def create_custom_action_registration_handler(run_action: RunAsyncAction, action_handler: AsyncActionHandler):
    def register_custom_action(custom_action: RegistrableCustomActionHandler[TCfg, D], decorators: list[Callable[[RegistrableCustomActionHandler], RegistrableCustomActionHandler]]):
        registrable_action = custom_action
        for decorator in decorators:
            registrable_action = decorator(registrable_action)
        factory_input = registrable_action.to_action_handler_factory_input()
        return ActionHandlerFactory(run_action, action_handler).create(
                factory_input.action,
                factory_input.config_validator,
                factory_input.input_validator,
            )(factory_input.handler)
    return register_custom_action