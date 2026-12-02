"""The streaming core: provider fallback, two deadlines, budget reserve/settle.

Keep `Event` and `explain_stream` exactly as named; the public and hidden tests import them."""
import asyncio
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field

from app.budget import DailyBudget, actual_cost_usd, estimate_cost_usd
from app.providers import LLMProvider, ProviderError


@dataclass(frozen=True)
class Event:
    kind: str                       # "meta" | "token" | "done" | "error"
    data: dict = field(default_factory=dict)


async def explain_stream(prompt: str, providers: Sequence[LLMProvider], *, tenant: str,
                         budget: DailyBudget, ttft_timeout_s: float, total_timeout_s: float,
                         max_output_tokens: int) -> AsyncIterator[Event]:
    """Yield Event("meta", ...), Event("token", ...)* and a final Event("done" | "error", ...).

    Rules, in order (see README.md for the full statement):
    - Try providers in the given order. Before each, reserve its estimate; skip an
      unaffordable provider without calling it.
    - Wait at most ttft_timeout_s (never past the overall deadline) for the first token.
      On timeout, ProviderError, or an empty stream before the first token: settle the
      reservation at 0 and try the next provider.
    - On the first token, emit "meta" {"provider": name}, then "token" {"text": ...} per token.
    - After the first token, never switch provider: a ProviderError now is a fatal
      "error" {"code": "upstream_interrupted", "partial": True}.
    - The whole call never runs past total_timeout_s from the start; past the deadline, emit
      "error" {"code": "deadline_exceeded", "partial": <any token sent yet>}.
    - On success, settle at the actual cost and emit
      "done" {"provider", "output_tokens", "cost_usd"}.
    - Every affordable provider failed before its first token: "error" {"code": "all_providers_failed"}.
      No provider was affordable: "error" {"code": "budget_exhausted"}.
    - Whatever happens, including the caller closing this generator early, close the
      provider's stream (aclose()) and settle its reservation at the actual cost of the
      tokens it produced.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + total_timeout_s
    attempted = 0

    for provider in providers:
        if loop.time() >= deadline:
            yield Event("error", {"code": "deadline_exceeded", "partial": False})
            return

        reserved = estimate_cost_usd(provider, prompt, max_output_tokens)
        if not budget.try_reserve(tenant, reserved):
            # Cannot afford this one; skip it without calling it.
            continue

        attempted += 1
        stream = None
        tokens = 0
        got_first = False
        settled = False

        def settle(amount: float) -> None:
            nonlocal settled
            if not settled:
                budget.settle(tenant, reserved, amount)
                settled = True

        try:
            try:
                stream = provider.stream(prompt, max_output_tokens)
            except ProviderError:
                settle(0.0)
                continue

            # ---- first token -------------------------------------------------
            remaining = deadline - loop.time()
            if remaining <= 0:
                settle(0.0)
                yield Event("error", {"code": "deadline_exceeded", "partial": False})
                return

            deadline_binding = remaining <= ttft_timeout_s
            wait_for_first = remaining if deadline_binding else ttft_timeout_s
            try:
                first = await asyncio.wait_for(stream.__anext__(), wait_for_first)
            except TimeoutError:
                settle(0.0)
                if deadline_binding:
                    yield Event("error", {"code": "deadline_exceeded", "partial": False})
                    return
                continue
            except ProviderError:
                settle(0.0)
                continue
            except StopAsyncIteration:
                settle(0.0)
                continue

            got_first = True
            tokens = 1
            yield Event("meta", {"provider": provider.name})
            yield Event("token", {"text": first})

            # ---- subsequent tokens ------------------------------------------
            while True:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    cost = actual_cost_usd(provider, prompt, tokens)
                    settle(cost)
                    yield Event("error", {"code": "deadline_exceeded", "partial": True})
                    return

                try:
                    token = await asyncio.wait_for(stream.__anext__(), remaining)
                except TimeoutError:
                    cost = actual_cost_usd(provider, prompt, tokens)
                    settle(cost)
                    yield Event("error", {"code": "deadline_exceeded", "partial": True})
                    return
                except ProviderError:
                    cost = actual_cost_usd(provider, prompt, tokens)
                    settle(cost)
                    yield Event("error", {"code": "upstream_interrupted", "partial": True})
                    return
                except StopAsyncIteration:
                    cost = actual_cost_usd(provider, prompt, tokens)
                    settle(cost)
                    yield Event("done", {
                        "provider": provider.name,
                        "output_tokens": tokens,
                        "cost_usd": cost,
                    })
                    return

                tokens += 1
                yield Event("token", {"text": token})
        finally:
            # Close the provider's own stream even when the consumer stops early.
            if stream is not None:
                aclose = getattr(stream, "aclose", None)
                if aclose is not None:
                    try:
                        await aclose()
                    except Exception:
                        pass
            if got_first:
                settle(actual_cost_usd(provider, prompt, tokens))
            else:
                settle(0.0)

    if attempted == 0:
        yield Event("error", {"code": "budget_exhausted"})
    else:
        yield Event("error", {"code": "all_providers_failed"})
