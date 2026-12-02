# AI usage

## Tools

- OpenCode (in-app coding agent, model: DeepSeek V4.1 Flash Free) to read the starter,
  implement `app/budget.py`, `app/stream.py` and `app/main.py`, and run the public tests plus
  extra local regression checks for fallback, deadlines, budgets and early close.

## What AI got wrong

- The first local deadline test assumed that any first-token timeout meant the overall deadline
  had passed. It actually fell back to the next provider and ended with `all_providers_failed`.
  The failing assertion showed me that the test setup was wrong; I made the overall deadline the
  binding timeout so the test exercised `deadline_exceeded`.
- An early idea was to raise the `429` inside the async-generator endpoint. I checked FastAPI's
  `fastapi.sse` routing and saw that the generator body runs only after the `200` SSE response has
  started, so I moved validation and the budget pre-check into a dependency that runs first.

## In my own words

1. Why is it safe to switch provider before the first token and not after?

   Before the first token nothing has been shown to the lawyer, so an invisible failed attempt can
   be retried on another provider without changing the answer. After the first token the user is
   already reading that provider's text, so switching would mix two different answers and make the
   explanation incoherent.

2. Which checks did you put before the stream starts, and why could they not be error events instead?

   I checked the tenant header, the clause length and the language, then checked that the tenant can
   afford the cheapest provider's worst-case estimate. These must be normal `422`/`429` responses
   because once the SSE response starts the status code is already `200` and can no longer change.
