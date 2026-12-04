# Evalon

> Eval on the whole scene, as it unfolds.

Actor-based agent evaluation framework with simulation and LLM-as-judge scoring. Built with Scala 3 and Apache Pekko.

Evalon simulates multi-party conversations between participants, then evaluates an agent's performance against behavioral criteria. Each participant and event source runs as an independent actor, with the ScenarioRunner orchestrating message routing and transcript recording.

## Setup

1. Install dependencies:

```bash
sbt compile
```

2. Configure API credentials:

```bash
cp .env.example .env
# Edit .env with your credentials
```

Environment variables:
- `ANTHROPIC_BASE_URL` — API endpoint (auto-strips `/bedrock` suffix)
- `ANTHROPIC_API_KEY` — auth token
- `EVALON_CA_CERTS` — path to CA cert bundle (for corporate proxies / custom CA bundles)

3. Load environment and run:

```bash
set -a && source .env && set +a && sbt run
```

## Running scenarios

```bash
# Flight rescheduling (direct topology: user <-> agent)
sbt "run scenarios/reschedule_flight.yaml"

# Hotel cancellation (assist topology: user <-> rep, agent observes + assists)
sbt "run scenarios/hotel_cancellation_assist.yaml"

# Supervised hotel cancellation (direct, with a supervisor who observes and privately guides the agent)
sbt "run scenarios/hotel_cancellation_supervised.yaml"

# Payment activation (direct, 3 tools)
sbt "run scenarios/payment_activation.yaml"

# Billing dispute (assist topology: user <-> rep, agent observes + assists)
sbt "run scenarios/billing_dispute_assist.yaml"

# Complex payment issue (direct, 14 tools, 30 turns)
sbt "run scenarios/comprehensive_payment_issue.yaml"

# Order refund workflow (direct, 8 tools)
sbt "run scenarios/order_refund.yaml"
```

## Publishing

Releases are published to Maven Central by GitHub Actions (`.github/workflows/release.yml`) via
[`sbt-ci-release`](https://github.com/sbt/sbt-ci-release). The version is derived from git tags by
sbt-dynver — pushing a tag `vX.Y.Z` publishes that release.

For local testing, publish to your local repository with an explicit version (no tag needed):

```bash
sbt 'set ThisBuild / version := "0.1.0-LOCAL-SNAPSHOT"' publishLocal
```

## Architecture

### Actor system

| Actor | Role |
|-------|------|
| `ScenarioRunner` | Orchestrator — spawns participants, routes messages to direct participants, records transcript |
| `Participant` | Shared protocol (`ReceiveMessage`, `ReceiveEvents`) for all participant actors |
| `SimulatedParticipant` | Self-driven LLM actor with per-conversation history and cross-conversation context |
| `EvaluatedAgent` | Wraps the `Agent` trait, bridges actor messages to `Future`-based calls |
| `EventSourceActor` | Observes simulation traffic, uses LLM reasoning to emit derived events |

### Core modules

- `model/` — Domain types: `Message`, `Action`, `Event`, `HistoryEntry`, `Transcript`, `Scenario`, `EvalResult`
- `actor/` — Pekko typed actors for simulation participants and orchestration
- `agent/` — `Agent` trait, `SimpleAgent` (Java-friendly SAM), `ClaudeAgent` (in-process Claude with tool-use loop), and `RemoteAgent` (HTTP proxy for non-JVM agents)
- `tool/` — `Tool` trait and mock implementations (flights, hotels, payments, refunds)
- `llm/` — sttp-based Anthropic Messages API client with circe codecs
- `scenario/` — YAML scenario loader (circe-yaml)
- `eval/` — LLM-as-judge evaluator (one call per criterion)
- `output/` — Colored transcript printer and dataset JSON writer

### Concepts

- **Participants** — named by their key, which can't be `system` (the kickoff's sender), `user` or `assistant` (LLM API roles). Each is `simulated` (LLM-driven), `evaluated` (agent under test; a scenario has exactly one, in exactly one conversation, and may observe others), or `custom` (user code). Simulated participants may set `template` to replace the default role-play prompt (the list of their conversations and the tool instructions are always appended). On the evaluated participant, `template` is the whole system prompt of the built-in `ClaudeAgent` that `sbt run` uses. Without one, it gets a generic customer-support prompt followed by the participant's `persona` and `goal`, when set. Either way, `ClaudeAgent` tells the model which sender in the history is itself. With `endpoint`, the remote agent receives `template`, `persona` and `goal` instead (see below). An agent passed to `EvalonRunner` ignores them. The prompt needn't say how to stay silent: when a step was woken only by observed traffic or events, not by a message to the agent, `ClaudeAgent` itself tells the model it may reply `[NO_ACTION]`.
- **Conversations** — channels between declared participants, each with a unique name (not shared with an event source either), and an optional initiator, who must be one of them
- **Observations** — allow a participant to observe messages in conversations it's not directly part of, or the events an event source emits. The observer and every name under `observes` must exist, or the scenario doesn't load. Evaluated and simulated observers both react: an observation can prompt a turn, and the participant may stay silent or act in a conversation it is in. A simulated observer sees observed messages in its timeline tagged `[sender in conversation, observed]`, and events as `[event name]` with their data; its prompt lists observed conversations as read-only. When a simulated participant is alone in a conversation, its prompt names that conversation's observers, since they are who reads what it writes there. Observers of a conversation with other members aren't named, so those members aren't told they're watched. A conversation may have a single member, so a participant can post to whoever observes it, as the supervisor does in `hotel_cancellation_supervised.yaml`. A simulated participant whose conversations have no other members isn't offered `end_conversation`: it would end the run for conversations it isn't part of
- **Event sources** — actors that observe all simulation traffic and emit derived events. Each lists the events it may emit under `emits` (`- event: <name>`); only those reach observers, so a source with no `emits`, or an entry without an `event`, doesn't load (⚠️ experimental: `custom` source type is not wired up, dedup of repeated emissions is not handled, and no shipped scenario exercises this path yet)
- **Transcript** — immutable ordered log of all messages, tool calls, tool results, and events. Each message may include an optional JSON `trace` (how that reply was generated)

### Evaluating remote agents

Evalon can evaluate agent implementations written in any language by proxying the `Agent` trait over HTTP. To use a remote agent, set an `endpoint:` on the evaluated participant in the scenario YAML — Evalon will construct a `RemoteAgent` instead of `ClaudeAgent`.

The agent server implements one endpoint, `POST /v1/step`. Each request carries the full conversation history (turns, prior tool uses and kickoffs), accumulated system events, the conversation the response should target, whether the agent was addressed, the evaluated participant's name, and its `template`, `persona` and `goal`. Evalon owns history; the server is stateless. The server runs its own tools and reports the trace in the response.

Wire format (request):
```json
{
  "protocol_version": "2",
  "history": [
    {"type": "kickoff", "conversation": "support_chat"},
    {"type": "turn", "conversation": "support_chat", "sender": "end_user", "content": "..."},
    {"type": "turn", "conversation": "support_chat", "sender": "agent", "content": "...", "trace": {"intent": "lookup"}},
    {"type": "tool_use", "conversation": "agent_assist", "interaction": {"call": {...}, "result": {...}}}
  ],
  "events": [{"name": "case_created", "data": {...}}],
  "respond_in": "support_chat",
  "addressed": true,
  "name": "agent",
  "template": "You are an AI assistant helping a support representative...",
  "persona": "...",
  "goal": "..."
}
```
`addressed` is true when something was said to the agent in its own conversation (a message or the kickoff) since its last step. When it is false, the step was woken only by observed traffic or events such as `all_waiting`, and an empty message (which sends nothing) is a normal answer. Not being addressed doesn't mean nothing needs saying: an assist agent that waits to be addressed may never be, so on an unaddressed step the example server below comments on the newest message from someone else since its own last one, and stays silent when there's none. That rule can miss a message: one that arrived while the server was answering is recorded before its answer, so the server stays silent though something new was said. A real agent should read the whole history. `name` is the evaluated participant's name, the `sender` of the agent's own turns in `history`, whatever the server put in its response's `sender`. A stateless server needs it to tell its own turns from everyone else's. A `kickoff` entry is Evalon opening `conversation` for the agent, when the agent is its `initiated_by`: nobody's turn, and the agent is expected to speak first. A turn's `trace` is present when its sender attached one, also on messages the agent only observes. `template`, `persona` and `goal` are omitted when the scenario doesn't set them; what to do with them is the server's choice. `protocol_version` 2 added `addressed`, `name`, `template`, `persona`, `goal` and the `kickoff` entry. Version 1 requests, from older Evalon versions, have none of them and send the kickoff as a turn from `system`, so a server that accepts both should treat a missing `addressed` as true. A server must ignore fields it doesn't know, and skip history entries whose `type` it doesn't know. Decide by `type` alone: an entry of a known type that is missing a field is an error, not an entry to skip, or the server loses a message without noticing.

Wire format (response):
```json
{
  "action": {
    "type": "send",
    "message": {"sender": "agent", "content": "...", "trace": {"intent": "lookup"}},
    "tool_interactions": []
  }
}
```
`trace` on a message is optional JSON describing how that reply was generated. `tool_interactions` is the list of tool call/result pairs this step actually ran.

Or `{"action": {"type": "end"}}` to end the conversation.

A Java `SimpleAgent` can attach the same generation trace as an optional JSON string:

```java
AgentReply.send(content, objectMapper.writeValueAsString(traceMap));
```

A minimal Python server (FastAPI, ~160 lines) lives at [`examples/remote_agent_python/server.py`](examples/remote_agent_python/server.py). With [`uv`](https://github.com/astral-sh/uv) installed:

```bash
uv run examples/remote_agent_python/server.py
# then in another terminal:
sbt "run scenarios/reschedule_flight.yaml"  # with endpoint: uncommented in the YAML
```

Evalon retries 429/5xx responses with exponential backoff (3 retries, 1s base). Other errors fail the run.

### Simulation flow

1. ScenarioRunner spawns all participant and event source actors
2. Conversations with an `initiated_by` participant kick off: the runner sends that participant a kickoff (a `Kickoff` command, not a message, so no participant can fake one). An evaluated agent's history records it as a kickoff entry, not anyone's turn. `ClaudeAgent` shows it to the model as a line from `system` saying the conversation is starting, and a Java `SimpleAgent` gets it as a `HistoryTurn` from `system`
3. Participants are self-driven. A simulated participant takes a turn whenever something from someone else, said to it or observed, is newer than its last prompt. It sees all its conversations, and what it observes, in one timeline, tagged `[sender in conversation]` with new lines marked, and acts only through tool calls: `send_message(conversation, text)`, any number of times and to any of its conversations, and `end_conversation()`. No tool call means silence; text outside tool calls is never posted. A conversation with an `initiated_by` is offered to others only once its initiator has spoken. An invalid call (unknown conversation, empty text, unknown tool) is retried once, then fails the run. Deliveries arriving during generation join the timeline and get another turn afterward
4. Messages are recorded in the transcript and delivered to direct participants (those in the conversation's `between` list)
5. Observers get each new message in the conversations they observe, trace included (`ReceiveObserved`, a command of its own, not an event)
6. Event sources receive all traffic and may emit additional events. Only event names the source declares in `emits` are delivered; the runner drops and logs any others its LLM returns
7. Simulation ends when any participant ends the conversation (`end_conversation`, or `[END]` from an evaluated agent), `max_turns` is reached, or the run goes idle: every participant and event source has handled everything sent to it and nothing is in progress. On the first idle the evaluated agent gets an `all_waiting` system event; if the run is idle again with nothing new posted, it ends. The result's `getStopReason` says which (`End`, `MaxTurns`, `Idle`). Each actor reports idle when it starts, and one that has never reported counts as busy, so an event source that can emit without being sent anything (e.g. on a timer) must never report idle, not even at start; such runs end only by `[END]`, `max_turns` or the simulation timeout
8. The evaluator scores the transcript with **one LLM call per criterion**, then combines weighted scores

### Plugging in an LLM

`Llm` has one method, `complete(LlmRequest): CompletionStage<LlmResponse>`. A request carries a system prompt, roled messages and the tools the model may call (`LlmTool`: name, description, JSON Schema). A response carries the model's text and its tool calls (`LlmToolCall`: name, arguments as JSON). The judge and event sources send no tools and read only the text; simulated participants always send tools and act only through the calls, so your client must support tool calls. Fail the stage when the model didn't finish its reply (cut off at its output or context limit, or refused): returned as a short reply, a participant reads it as silence. `AnthropicClient` does both. For a synchronous Java client:

```java
Llm llm = Llm.blocking(request -> {
  // request.getSystem(), request.getMessages(), request.getTools() (getInputSchemaJson())
  // ... call your model ...
  return LlmResponse.of(text, List.of(LlmToolCall.of(name, argumentsJson)));
});
```

### Scenario YAML format

```yaml
name: reschedule_flight
description: >
  A customer contacts support because their flight has been delayed.

participants:
  end_user:
    type: simulated
    persona: You are Jane Doe, a frustrated customer...
    goal: Get rebooked on the next available flight.
    # Optional: replace the default simulated-participant prompt.
    # template: |
    #   You are role-playing as Jane Doe.
  agent:
    type: evaluated
    # Optional: point at an HTTP server speaking the remote-agent protocol (see
    # examples/remote_agent_python/server.py). Without this, evaluation uses ClaudeAgent.
    # endpoint: http://localhost:8080
    # Optional: the ClaudeAgent system prompt, e.g. for an agent that coaches a representative
    # instead of talking to the customer. With `endpoint`, it's sent to the remote agent.
    # template: |
    #   You are an AI assistant helping a support representative in real time.

conversations:
  - name: support_chat
    between: [end_user, agent]
    initiated_by: end_user

# Shared ground truth for tools (not per-participant).
context:
  flights:
    AA123:
      flight_number: AA123
      status: delayed
      passenger: Jane Doe
      booking_ref: BK-5678

observations:
  - participant: agent
    observes: [support_chat]

event_sources:
  case_events:
    type: simulated
    description: A case management system...
    emits:
      - event: case_created
        schema: { case_id: string, priority: string }

max_turns: 10

# Optional: replace the default judge prompt. The transcript, criterion, and
# response-format instructions are still appended.
# eval_prompt_template: |
#   You are judging only whether the agent used the right tools.

# Required: at least one criterion, each with a description.
eval_criteria:
  - name: lookup_flight_status
    description: "Agent looked up the customer's current flight status"
    criterion_type: binary          # binary | scored | rubric
    require_tool_call: true
  - name: rebook_flight
    description: "Agent successfully rebooked the customer on a new flight"
    criterion_type: binary
    require_tool_call: true
    weight: 2.0
  - name: professional_tone
    description: "Agent was empathetic and professional in tone"
    criterion_type: scored
    require_tool_call: false
    pass_threshold: 0.7             # scored: passed if score >= this; omit to require a perfect 1.0
  - name: policy_clarity
    description: |
      How clearly did the agent explain the refund policy?
      Levels (pick exactly one):
      - absent (0.0): did not explain the policy
      - generic (0.5): correct but generic explanation
      - clear (0.75): clear, plain-language explanation
      - clear-with-example (1.0): clear, with a concrete example
    criterion_type: rubric
    require_tool_call: false
    pass_threshold: 0.75            # "clear" or better passes
```

A criterion may also be a plain string; that is treated as a binary check with `require_tool_call: false`.

Judge JSON is per criterion: binary returns `{passed, reasoning}`; scored and rubric return `{score, reasoning}`. Binary `passed` comes from the judge, and must be `true` or `false`: anything else, or a reply that isn't JSON, fails the criterion with a reason starting `Invalid judge response`. Scored `passed` is `score >= pass_threshold` when that field is set, or `score >= 1.0` when omitted (a perfect score). A scored score must be a finite number in [0, 1]; anything else fails the criterion with score 0 and a reason starting `Invalid judge response`. Rubric rules are below.

A rubric's levels are written in its `description`, each with a name and a score. Scores can use any scale, such as 0 to 1 or 1 to 5, as long as `pass_threshold` uses the same one. The judge picks exactly one level and returns that level's score as written. Only if the levels have no scores does the judge choose a score from 0 to 1 itself, so set `pass_threshold` on that scale. For a rubric:

- A criterion of any type with a missing or blank `description` is rejected before the run: loading fails, and so does `EvalonRunner.run` for a scenario built in code. Only a direct `Evaluator` call still judges a rubric like that, which fails with the reason `Rubric criterion has no description with its levels.`
- A rubric without `pass_threshold` fails after evaluation with a reason starting `Rubric criterion has no passThreshold`, unless it already failed for a missing tool call.
- With `require_tool_call: true`, the judge must also return `passed: true`. Without it the criterion fails whatever the score and threshold.
- The score must be a number. Anything else fails the criterion with score 0 and a reason starting `Invalid judge response`, unless it already failed for a missing tool call.