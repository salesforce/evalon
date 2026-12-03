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
from pydantic import BaseModel, Discriminator, Tag
from typing import Annotated, Any, Literal, Optional, Union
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


class Kickoff(BaseModel):
    # Added in protocol_version "2": Evalon opening the conversation for us. Nobody's turn.
    type: Literal["kickoff"]
    conversation: str


class Other(BaseModel):
    # An entry type this server doesn't know, from a newer Evalon. Skip it; don't reject the step.
    type: str


KNOWN_TYPES = {"turn", "tool_use", "kickoff"}


def entry_type(entry: Any) -> str:
    # Pick the model by the type tag alone, before validating the rest. A known type then has to
    # have its fields: a turn missing its content is an error, not an unknown entry to skip.
    tag = entry.get("type") if isinstance(entry, dict) else getattr(entry, "type", None)
    return tag if tag in KNOWN_TYPES else "other"


HistoryEntry = Annotated[
    Union[
        Annotated[Turn, Tag("turn")],
        Annotated[ToolUse, Tag("tool_use")],
        Annotated[Kickoff, Tag("kickoff")],
        Annotated[Other, Tag("other")],
    ],
    Discriminator(entry_type),
]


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
    # Added in "2": the evaluated participant's name, the sender of our own turns in history.
    # Version "1" had no such field, and the agent was usually called "agent".
    name: str = "agent"
    # Added in "2": the evaluated participant's prompt fields, each omitted when unset.
    template: Optional[str] = None
    persona: Optional[str] = None
    goal: Optional[str] = None


def send(content: str) -> dict:
    # An empty message sends nothing.
    return {
        "action": {
            "type": "send",
            # Evalon sets the sender to the evaluated participant's name, whatever we put here.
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
    turns = [e for e in req.history if isinstance(e, Turn)]
    if req.addressed and not turns:
        # Only the kickoff so far: we open the conversation.
        return send("Hello from the remote agent. How can I help?")
    if req.addressed:
        # Someone wrote to us in respond_in: echo their latest message there. Not "the latest
        # since our last message": one that arrived while we were answering is recorded before
        # our answer, so that scan would miss it.
        said = [t for t in turns if t.conversation == req.respond_in and t.sender != req.name]
        last = said[-1].content if said else "(no prior message)"
        return send(f"Echo from remote agent: {last}")
    # Not addressed, but there may be something new in a conversation we observe. An assist agent
    # has to speak up here: if it waited to be addressed, nobody might ever address it. "New"
    # means said by someone else since our last message, which can miss what arrived while we
    # were answering. A real agent would read the whole history instead.
    new = []
    for t in reversed(turns):
        if t.sender == req.name:
            break
        new.append(t)
    if new:
        last = new[0]
        return send(f"Noticed in {last.conversation}: {last.content}")
    # Nothing since our last message, e.g. all_waiting after we already answered, or a message
    # that arrived while we were answering (see above): stay silent.
    return send("")


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080)
