"""UsageRecorder writes one llm_usage row per LLM call."""

from collections.abc import Iterator

import pytest
from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, LLMResult
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from etl_studio.db import Base, make_engine, make_session_factory
from etl_studio.db.models import Connection, LlmUsage, Thread
from etl_studio.llm.usage import UsageRecorder


@pytest.fixture
def session_factory() -> Iterator[sessionmaker[Session]]:
    engine = make_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = make_session_factory(engine)
    with factory() as s:  # llm_usage.thread_id is a FK, so the thread must exist
        conn = Connection(name="local", kind="sqlserver", config={}, created_by="u")
        s.add(conn)
        s.flush()
        s.add(Thread(id="t1", title="t", provider="groq", connection_id=conn.id, created_by="u"))
        s.commit()
    yield factory
    engine.dispose()


def _rows(factory: sessionmaker[Session]) -> list[LlmUsage]:
    with factory() as s:
        return list(s.scalars(select(LlmUsage)))


def _ai(text: str, i: int, o: int) -> AIMessage:
    return AIMessage(
        text, usage_metadata={"input_tokens": i, "output_tokens": o, "total_tokens": i + o}
    )


def test_usage_recorder_writes_row(session_factory: sessionmaker[Session]) -> None:
    model = GenericFakeChatModel(messages=iter([_ai("hi", 7, 3)]))
    recorder = UsageRecorder(session_factory, "groq", "m", "requirements", "t1")
    model.invoke("x", config={"callbacks": [recorder]})
    (row,) = _rows(session_factory)
    assert (row.input_tokens, row.output_tokens, row.stage, row.thread_id) == (
        7,
        3,
        "requirements",
        "t1",
    )
    assert (row.provider, row.model) == ("groq", "m")


def test_usage_recorder_sums_generations(session_factory: sessionmaker[Session]) -> None:
    recorder = UsageRecorder(session_factory, "azure_openai", "gpt", "plan")
    result = LLMResult(
        generations=[
            [ChatGeneration(message=_ai("a", 5, 1))],
            [ChatGeneration(message=_ai("b", 2, 4))],
        ]
    )
    recorder.on_llm_end(result)
    (row,) = _rows(session_factory)
    assert (row.input_tokens, row.output_tokens, row.thread_id) == (7, 5, None)


def test_usage_recorder_without_usage_metadata_records_zero(
    session_factory: sessionmaker[Session],
) -> None:
    recorder = UsageRecorder(session_factory, "groq", "m", "plan")
    recorder.on_llm_end(LLMResult(generations=[[ChatGeneration(message=AIMessage("no usage"))]]))
    (row,) = _rows(session_factory)
    assert (row.input_tokens, row.output_tokens) == (0, 0)
