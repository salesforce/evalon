/*
 * Copyright (c) 2025, Salesforce, Inc.
 * SPDX-License-Identifier: Apache-2
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.salesforce.spearhead.evalon.agent

import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

import io.circe.Json
import org.scalatest.funsuite.AnyFunSuite

import com.salesforce.spearhead.evalon.actor.Participant
import com.salesforce.spearhead.evalon.llm.*
import com.salesforce.spearhead.evalon.model.*

class ClaudeAgentTest extends AnyFunSuite:

  private given ExecutionContext = ExecutionContext.global

  /**
   * A client that always requests a (nonexistent) tool, so the agent's loop never reaches a final
   * text answer and keeps recursing until maxToolRounds is exhausted.
   */
  private class ToolLoopingClient
      extends AnthropicClient("http://unused", "unused", backend = null):
    override def createMessage(request: CreateMessageRequest): Future[CreateMessageResponse] =
      Future.successful(
        CreateMessageResponse(
          id = "resp",
          content = List(ContentBlock.ToolUseBlock("call-1", "noop", Json.obj())),
          stopReason = "tool_use",
          usage = Usage(0, 0)
        )
      )

  test("exhausting maxToolRounds returns a visible message, not an empty send") {
    val agent = ClaudeAgent(
      tools = Map.empty,
      client = ToolLoopingClient(),
      maxToolRounds = 2
    )

    val action =
      Await.result(
        agent.step(AgentStep(Nil, Nil, "chat", addressed = true, name = "agent")),
        5.seconds
      )

    val expected = "Reached the maximum of 2 tool-use rounds without completing the request."
    action match
      case Action.Send(message, toolTrace) =>
        assert(message.sender == "agent")
        assert(message.content == expected) // non-empty, so the runner won't drop it
        assert(toolTrace.size == 2) // one (tool-not-found) interaction per round before exhaustion
      case other =>
        fail(s"expected Action.Send, got $other")
  }

  /**
   * A client that answers with `reply` and records each request's last message and system prompt.
   */
  private class RecordingClient(reply: String)
      extends AnthropicClient("http://unused", "unused", backend = null):
    @volatile var lastPrompt: String = ""
    @volatile var lastSystem: String = ""
    @volatile var lastMessages: List[String] = Nil
    override def createMessage(request: CreateMessageRequest): Future[CreateMessageResponse] =
      lastMessages = request.messages.map(_.hcursor.get[String]("content").getOrElse(""))
      lastPrompt = lastMessages.last
      lastSystem = request.system
      Future.successful(
        CreateMessageResponse(
          id = "resp",
          content = List(ContentBlock.TextBlock(reply)),
          stopReason = "end_turn",
          usage = Usage(0, 0)
        )
      )

  private val history = List(HistoryEntry.Turn("chat", "end_user", "My flight is delayed"))

  test("an addressed step must be answered; only an unaddressed one offers [NO_ACTION]") {
    val client = RecordingClient("I can help with that.")
    val agent = ClaudeAgent(Map.empty, client)
    def prompt(addressed: Boolean) =
      Await.result(
        agent.step(AgentStep(history, Nil, "chat", addressed = addressed, name = "agent")),
        5.seconds
      )
      client.lastPrompt

    assert(prompt(addressed = true) == """[system]: Respond now in the "chat" conversation.""")
    assert(!prompt(addressed = true).contains(Signals.NoAction))
    assert(prompt(addressed = false).contains(Signals.NoAction))
  }

  test("the kickoff is shown to the model as the system's opening line") {
    val client = RecordingClient("Hello!")
    val agent = ClaudeAgent(Map.empty, client)
    Await.result(
      agent.step(
        AgentStep(List(HistoryEntry.Kickoff("chat")), Nil, "chat", addressed = true, name = "agent")
      ),
      5.seconds
    )
    assert(
      client.lastMessages.head == s"[system in chat]: ${Participant.KickoffMessage.content}",
      client.lastMessages
    )
  }

  test("the model is told which sender in the history is itself, whatever the prompt says") {
    // The agent's own turns reach the model tagged with its name, like everyone else's.
    val client = RecordingClient("Sure.")
    val agent = ClaudeAgent(Map.empty, client, systemPrompt = "You coach the rep.")
    val turns = List(
      HistoryEntry.Turn("assist", "representative", "Customer wants a refund"),
      HistoryEntry.Turn("assist", "concierge", "Check the order first")
    )
    val action = Await.result(
      agent.step(AgentStep(turns, Nil, "assist", addressed = true, name = "concierge")),
      5.seconds
    )
    assert(client.lastSystem.startsWith("You coach the rep.\n\n"), client.lastSystem)
    assert(client.lastSystem.contains("[concierge in ...]"), client.lastSystem)
    action match
      case Action.Send(message, _) => assert(message.sender == "concierge")
      case other => fail(s"expected Action.Send, got $other")
  }

  test("[NO_ACTION] on an unaddressed step sends nothing") {
    val agent = ClaudeAgent(Map.empty, RecordingClient(Signals.NoAction))
    val events = List(Event(Event.AllWaiting, Map.empty))
    Await.result(
      agent.step(AgentStep(history, events, "chat", addressed = false, name = "agent")),
      5.seconds
    ) match
      case Action.Send(message, _) => assert(message.content.isEmpty)
      case other => fail(s"expected an empty send, got $other")
  }

  test("an unaddressed step with no history offers [NO_ACTION], not an invitation to begin") {
    // A scenario with no initiator reaches all_waiting before anyone has spoken; a source event can
    // also arrive first. Neither asks the agent to open the conversation.
    val client = RecordingClient(Signals.NoAction)
    val agent = ClaudeAgent(Map.empty, client)
    List(
      Event(Event.AllWaiting, Map.empty),
      Event("flight_status", Map("delay" -> Json.fromInt(90)))
    ).foreach { event =>
      val action =
        Await.result(
          agent.step(AgentStep(Nil, List(event), "chat", addressed = false, name = "agent")),
          5.seconds
        )
      assert(client.lastPrompt.contains(Signals.NoAction), (event, client.lastPrompt))
      assert(!client.lastPrompt.contains("Please begin"), (event, client.lastPrompt))
      action match
        case Action.Send(message, _) => assert(message.content.isEmpty, event)
        case other => fail(s"expected an empty send, got $other")
    }
  }
