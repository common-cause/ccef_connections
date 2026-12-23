"""OpenAI chat model connector, built on langchain."""

import logging
import os
from typing import Any, Optional, Type

from langchain_core.prompts import ChatPromptTemplate
from langchain.chat_models import init_chat_model
from pydantic import BaseModel

from ..core.base import BaseConnection
from ..core.retry import retry_openai_operation
from ..exceptions import ConnectionError, CredentialError

logger = logging.getLogger(__name__)

# OpenAI answers an exhausted quota or a billing problem with HTTP 429, the same
# status as a rate limit, so the SDK retries it although no wait can fix it. Each
# call then costs three requests plus backoff before it fails, which stalls a
# worker pool making many calls.
_QUOTA_ERROR_CODES = frozenset(
    {"insufficient_quota", "billing_hard_limit_reached", "billing_not_active"}
)


def _mark_if_quota(response: Any) -> None:
    """Set the SDK's own ``x-should-retry`` header to false on a quota 429."""
    try:
        error = response.json()["error"]
        codes = {error.get("code"), error.get("type")}
    except Exception:  # not OpenAI's error shape: leave the SDK's default alone
        return
    if codes & _QUOTA_ERROR_CODES:
        response.headers["x-should-retry"] = "false"


def _stop_quota_retry(response: Any) -> None:
    """httpx response hook: fail on the first quota 429 instead of retrying."""
    if response.status_code == 429:
        response.read()
        _mark_if_quota(response)


async def _stop_quota_retry_async(response: Any) -> None:
    """Async twin of :func:`_stop_quota_retry`."""
    if response.status_code == 429:
        await response.aread()
        _mark_if_quota(response)


def _install_quota_hooks(llm: Any) -> None:
    """
    Attach the quota hooks to a chat model's HTTP clients.

    langchain shares one cached httpx client between models, so this checks
    before adding. If a langchain or openai release moves the client, the hook
    is skipped and quota errors go back to the SDK's bounded retry.
    """
    for attr, hook in (
        ("root_client", _stop_quota_retry),
        ("root_async_client", _stop_quota_retry_async),
    ):
        http_client = getattr(getattr(llm, attr, None), "_client", None)
        hooks = getattr(http_client, "event_hooks", None)
        if not isinstance(hooks, dict):
            continue
        response_hooks = list(hooks.get("response", []))
        if hook not in response_hooks:
            http_client.event_hooks = {**hooks, "response": [*response_hooks, hook]}


class OpenAIConnector(BaseConnection):
    """
    OpenAI connector that returns langchain chat models.

    Reads the key from ``OPENAI_API_KEY_PASSWORD``. Methods connect on first use.

    Examples:
        >>> connector = OpenAIConnector()
        >>> llm = connector.get_chat_model("gpt-4o")
        >>> response = llm.invoke("Hello, how are you?")
    """

    def __init__(self) -> None:
        super().__init__()
        self._api_key: Optional[str] = None

    def connect(self) -> None:
        """
        Load the API key. Makes no API call.

        langchain reads the key from the environment, so this sets
        ``OPENAI_API_KEY`` for the whole process. disconnect() does not unset it.

        Raises:
            CredentialError: If the OpenAI API key is missing
            ConnectionError: If anything else fails
        """
        try:
            api_key = self._credential_manager.get_openai_key()
            os.environ["OPENAI_API_KEY"] = api_key
            self._api_key = api_key
            self._is_connected = True
            logger.info("Successfully connected to OpenAI")
        except CredentialError:
            logger.error("Failed to connect to OpenAI: missing credentials")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to OpenAI: {str(e)}")
            raise ConnectionError(f"Failed to connect to OpenAI: {str(e)}") from e

    def disconnect(self) -> None:
        self._api_key = None
        self._is_connected = False
        logger.debug("Disconnected from OpenAI")

    def health_check(self) -> bool:
        """Whether an API key is loaded. Makes no API call."""
        return self._is_connected and self._api_key is not None

    def get_chat_model(
        self,
        model: str = "gpt-4o",
        temperature: float = 0.1,
        **kwargs: Any,
    ) -> Any:
        """
        Get a configured langchain chat model.

        Rate limits and transient errors are retried by the ``openai`` SDK
        (``max_retries=2`` unless overridden). An exhausted quota or billing
        problem raises ``openai.RateLimitError`` on the first response.

        Args:
            model: Model name
            temperature: Sampling temperature
            **kwargs: Passed to langchain's ``init_chat_model``

        Returns:
            ChatOpenAI instance
        """
        if not self._is_connected:
            self.connect()

        logger.debug(f"Creating chat model: {model} (temperature={temperature})")
        llm = init_chat_model(
            model, model_provider="openai", temperature=temperature, **kwargs
        )
        _install_quota_hooks(llm)
        return llm

    @retry_openai_operation
    def invoke_with_structured_output(
        self,
        model: str,
        system_prompt: str,
        user_content: str,
        response_model: Type[BaseModel],
        temperature: float = 0.1,
    ) -> BaseModel:
        """
        Send one system and one user message and parse the reply into a model.

        Args:
            model: Model name (e.g., "gpt-4o")
            system_prompt: System prompt
            user_content: User message content
            response_model: Pydantic model class for the output
            temperature: Sampling temperature

        Returns:
            Instance of response_model

        Examples:
            >>> class Analysis(BaseModel):
            ...     sentiment: str
            ...     summary: str
            >>> result = connector.invoke_with_structured_output(
            ...     "gpt-4o",
            ...     "You are a helpful assistant.",
            ...     "Analyze this text: I love this product!",
            ...     Analysis,
            ... )
            >>> print(result.sentiment, result.summary)
        """
        llm = self.get_chat_model(model, temperature=temperature)
        structured_llm = llm.with_structured_output(response_model)

        prompt_template = ChatPromptTemplate.from_messages(
            [("system", "{system_prompt}"), ("human", "{user_content}")]
        )

        chain = prompt_template | structured_llm
        result = chain.invoke({"system_prompt": system_prompt, "user_content": user_content})

        logger.debug(f"Received structured output: {type(result).__name__}")
        return result

    def create_prompt_template(self, messages: list) -> ChatPromptTemplate:
        """
        Create a ChatPromptTemplate from a list of (role, content) tuples.

        Examples:
            >>> template = connector.create_prompt_template([
            ...     ("system", "You are a helpful assistant."),
            ...     ("human", "{user_input}")
            ... ])
        """
        return ChatPromptTemplate.from_messages(messages)
