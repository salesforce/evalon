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
import scala.concurrent.{Await, ExecutionContext}

import io.circe.Json
import io.circe.parser.parse
import org.scalatest.funsuite.AnyFunSuite
import sttp.client4.StringBody
import sttp.client4.testing.{BackendStub, ResponseStub}

import com.salesforce.spearhead.evalon.Main
import com.salesforce.spearhead.evalon.model.*

class RemoteAgentTest extends AnyFunSuite:

  private given ExecutionContext = ExecutionContext.global

  private val endResponse = """{"action":{"type":"end"}}"""

  /** Steps a RemoteAgent once against a stub server and returns the JSON body it posted. */
  private def postedBody(
      prompt: RemoteAgent.Prompt,
      addressed: Boolean,
      name: String = "agent",
      history: List[HistoryEntry] = Nil
  ): Json =
    @volatile var body = Option.empty[String]
    val backend = BackendStub.asynchronousFuture.whenAnyRequest.thenRespondF { request =>
      body = request.body match
        case StringBody(s, _, _) => Some(s)
        case _ => None
      scala.concurrent.Future.successful(ResponseStub.adjust(endResponse))
    }
    val agent = RemoteAgent("http://agent.test", backend, prompt)
    val step = AgentStep(history, Nil, respondIn = "chat", addressed = addressed, name = name)
    assert(Await.result(agent.step(step), 5.seconds) == Action.End)
    parse(body.getOrElse(fail("no request body"))).fold(e => fail(e.getMessage), identity)

  test("a step tells the remote agent whether it was addressed") {
    List(true, false).foreach { addressed =>
      val json = postedBody(RemoteAgent.Prompt(), addressed)
      assert(json.hcursor.get[Boolean]("addressed") == Right(addressed), json)
    }
  }

  test("a step tells the remote agent its own name, so it can find its turns in the history") {
    // The agent's turns carry the evaluated participant's name as sender, whatever it is.
    val json = postedBody(RemoteAgent.Prompt(), addressed = true, name = "concierge")
    assert(json.hcursor.get[String]("name") == Right("concierge"), json)
  }

  test("the kickoff is sent as an entry of its own type, not as a turn") {
    // A server tells the kickoff apart by type, not by a sender name a participant could share.
    val history = List(
      HistoryEntry.Kickoff("chat"),
      HistoryEntry.Turn("chat", "agent", "Hello, how can I help?")
    )
    val json = postedBody(RemoteAgent.Prompt(), addressed = true, history = history)
    val sent = json.hcursor.get[List[Json]]("history").fold(e => fail(e.getMessage), identity)
    assert(sent.head == parse("""{"type":"kickoff","conversation":"chat"}""").toOption.get)
    assert(sent.map(_.as[HistoryEntry]) == history.map(Right(_)), "round-trips")
  }

  test("blank prompt fields from a direct caller are omitted, and set ones trimmed") {
    // Main reads the scenario through Text.present, but a caller can build a Prompt directly.
    List("", "   ", " \u200b", "\n").foreach { blank =>
      val json = postedBody(RemoteAgent.Prompt(Some(blank), Some(blank), Some(blank)), true)
      val keys = json.asObject.map(_.keys.toSet).getOrElse(Set.empty)
      assert(Set("template", "persona", "goal").intersect(keys).isEmpty, (blank, json))
    }
    val padded = postedBody(RemoteAgent.Prompt(Some("  You coach the rep.\n")), true).hcursor
    assert(padded.get[String]("template") == Right("You coach the rep."))
  }

  test("a step carries the evaluated participant's prompt fields, omitting unset ones") {
    val full = postedBody(
      RemoteAgent.Prompt(Some("You coach the rep."), Some("A calm agent"), Some("Resolve it")),
      addressed = true
    ).hcursor
    assert(full.get[String]("template") == Right("You coach the rep."))
    assert(full.get[String]("persona") == Right("A calm agent"))
    assert(full.get[String]("goal") == Right("Resolve it"))

    val bare = postedBody(RemoteAgent.Prompt(), addressed = true)
    assert(bare.hcursor.get[String]("protocol_version") == Right("2"), bare)
    val keys = bare.asObject.map(_.keys.toSet).getOrElse(Set.empty)
    assert(
      keys == Set("protocol_version", "history", "events", "respond_in", "addressed", "name"),
      bare
    )
  }

  test("the prompt sent to a remote agent comes from the evaluated participant, blanks dropped") {
    def scenario(agent: ParticipantConfig) = Scenario(
      name = "remote",
      description = "remote prompt",
      participants = Map(
        "end_user" -> ParticipantConfig("end_user", persona = "A customer", goal = "Get help"),
        "agent" -> agent
      ),
      conversations = List(ConversationConfig("chat", List("end_user", "agent"), Some("end_user")))
    )
    val configured = ParticipantConfig(
      "agent",
      ParticipantType.Evaluated,
      persona = " A calm agent\n",
      goal = "Resolve it",
      template = Some("You coach the rep."),
      endpoint = Some("http://agent.test")
    )
    assert(
      Main.remotePrompt(scenario(configured)) ==
        RemoteAgent.Prompt(Some("You coach the rep."), Some("A calm agent"), Some("Resolve it"))
    )
    val blank = configured.copy(persona = "  ", goal = "\u200b", template = Some(""))
    assert(Main.remotePrompt(scenario(blank)) == RemoteAgent.Prompt())
  }
