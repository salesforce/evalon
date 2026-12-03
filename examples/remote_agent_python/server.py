# /// script
# requires-python = ">=3.10"
# dependencies = [
#   "fastapi",
#   "uvicorn",
# ]
# ///
"""Minimal reference server for the Evalon remote-agent protocol.

Run:
    uv run server.py

Then point a scenario's evaluated participant at it:
    participants:
      agent:
        type: evaluated
        endpoint: http://localhost:8080
"""

from fastapi import FastAPI
from pydantic import BaseModel
from typing import Any, Literal, Optional, Union
import uvicorn

app = FastAPI()


class Turn(BaseModel):
    type: Literal["turn"]
    conversation: str
    sender: str
    content: str


class ToolCall(BaseModel):
    tool_name: str
    arguments: dict[str, Any]


class ToolResult(BaseModel):
    tool_name: str
    arguments: dict[str, Any]
    result: Any
    error: Optional[str] = None


class ToolInteraction(BaseModel):
    call: ToolCall
    result: ToolResult


class ToolUse(BaseModel):
    type: Literal["tool_use"]
    conversation: str
    interaction: ToolInteraction


HistoryEntry = Union[Turn, ToolUse]


class Event(BaseModel):
    name: str
    data: dict[str, Any] = {}


class StepRequest(BaseModel):
    protocol_version: str
    history: list[HistoryEntry]
    events: list[Event]
    respond_in: str
    # Added in protocol_version "2". False when the step was woken only by observed traffic or
    # events (such as all_waiting), not by a message to the agent. A version "1" request doesn't
    # have it, hence the default.
    addressed: bool = True
    # Added in "2": the evaluated participant's prompt fields, each omitted when unset.
    template: Optional[str] = None
    persona: Optional[str] = None
    goal: Optional[str] = None


def send(content: str) -> dict:
    # An empty message sends nothing.
    return {
        "action": {
            "type": "send",
            "message": {"sender": "agent", "content": content},
            "tool_interactions": [],
        }
    }


@app.post("/v1/step")
def step(req: StepRequest):
    # Look at req.history (a mix of Turn and ToolUse entries) and req.events.
    # Decide what to say in req.respond_in. Run any tools yourself; report them in tool_interactions.
    # A real agent would use req.template (and persona, goal) as or in its system prompt.
    #
    # Evalon keeps the history, so "new" means: said by someone else since our last message.
    new = []
    for e in reversed(req.history):
        if isinstance(e, Turn):
            if e.sender == "agent":
                break
            new.append(e)
    if req.addressed:
        last = new[0].content if new else "(no prior message)"
        return send(f"Echo from remote agent: {last}")
    if new:
        # Not addressed, but there's something new in a conversation we observe. An assist agent
        # has to speak up here: if it waited to be addressed, nobody might ever address it.
        last = new[0]
        return send(f"Noticed in {last.conversation}: {last.content}")
    # Nothing new, e.g. all_waiting after we already answered: stay silent.
    return send("")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)
