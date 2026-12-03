"""Record token usage per LLM call into ``llm_usage``."""

from typing import Any

from langchain_core.callbacks import BaseCallbackHandler
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, LLMResult
from sqlalchemy.orm import Session, sessionmaker

from etl_studio.db.models import LlmUsage
from etl_studio.llm.gateway import ProviderName


class UsageRecorder(BaseCallbackHandler):
    """Callback that inserts one ``LlmUsage`` row when an LLM call ends.

    LangChain logs and swallows callback errors by default, so a failed usage write never
    breaks the user's request; it shows up in the logs instead.
    """

    def __init__(
        self,
        session_factory: sessionmaker[Session],
        provider: ProviderName,
        model: str,
        stage: str,
        thread_id: str | None = None,
    ) -> None:
        self._session_factory = session_factory
        self.provider = provider
        self.model = model
        self.stage = stage
        self.thread_id = thread_id

    def on_llm_end(self, response: LLMResult, **kwargs: Any) -> None:
        input_tokens = output_tokens = 0
        for generations in response.generations:
            for gen in generations:
                if not (isinstance(gen, ChatGeneration) and isinstance(gen.message, AIMessage)):
                    continue
                usage = gen.message.usage_metadata
                if usage:
                    input_tokens += usage["input_tokens"]
                    output_tokens += usage["output_tokens"]
        with self._session_factory() as s:
            s.add(
                LlmUsage(
                    thread_id=self.thread_id,
                    stage=self.stage,
                    provider=self.provider,
                    model=self.model,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                )
            )
            s.commit()
