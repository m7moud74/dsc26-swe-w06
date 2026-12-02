"""The HTTP layer around explain_stream.

Keep `StreamSettings` and `create_app` exactly as named; the public and hidden tests import
them."""
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Header, Request
from fastapi.responses import JSONResponse
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import BaseModel, Field

from app.budget import DailyBudget, estimate_cost_usd
from app.providers import LLMProvider, build_prompt
from app.stream import explain_stream


@dataclass
class StreamSettings:
    ttft_timeout_s: float = 2.0
    total_timeout_s: float = 20.0
    max_output_tokens: int = 400


class _ExplainRequest(BaseModel):
    clause_text: str = Field(min_length=1, max_length=8000)
    language: Literal["ar", "en"]


@dataclass
class _PreparedRequest:
    tenant: str
    prompt: str


class _BudgetExhausted(Exception):
    pass


def create_app(providers: Sequence[LLMProvider], budget: DailyBudget,
               settings: StreamSettings | None = None) -> FastAPI:
    """Return a NEW FastAPI app exposing POST /v1/clauses/explain."""
    providers = list(providers)
    settings = settings or StreamSettings()
    app = FastAPI()

    @app.exception_handler(_BudgetExhausted)
    async def _budget_exhausted_handler(request: Request, exc: _BudgetExhausted) -> JSONResponse:
        return JSONResponse(
            status_code=429,
            media_type="application/problem+json",
            content={
                "type": "/problems/budget-exhausted",
                "title": "Daily AI budget exhausted",
                "status": 429,
            },
        )

    async def prepare(
        payload: _ExplainRequest,
        tenant: Annotated[str, Header(alias="X-Tenant-ID", min_length=1, max_length=64)],
    ) -> _PreparedRequest:
        prompt = build_prompt(payload.clause_text, payload.language)
        if providers:
            cheapest = min(
                estimate_cost_usd(provider, prompt, settings.max_output_tokens)
                for provider in providers
            )
            if budget.remaining(tenant) < cheapest:
                raise _BudgetExhausted()
        return _PreparedRequest(tenant=tenant, prompt=prompt)

    @app.post("/v1/clauses/explain", response_class=EventSourceResponse)
    async def explain_clause(
        prepared: Annotated[_PreparedRequest, Depends(prepare)],
    ) -> AsyncIterator[ServerSentEvent]:
        async for event in explain_stream(
            prepared.prompt,
            providers,
            tenant=prepared.tenant,
            budget=budget,
            ttft_timeout_s=settings.ttft_timeout_s,
            total_timeout_s=settings.total_timeout_s,
            max_output_tokens=settings.max_output_tokens,
        ):
            yield ServerSentEvent(event=event.kind, data=event.data)

    return app
