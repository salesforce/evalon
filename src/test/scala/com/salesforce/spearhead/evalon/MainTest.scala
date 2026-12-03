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

package com.salesforce.spearhead.evalon

import java.nio.file.Path

import org.scalatest.funsuite.AnyFunSuite

import com.salesforce.spearhead.evalon.model.*
import com.salesforce.spearhead.evalon.scenario.ScenarioLoader

class MainTest extends AnyFunSuite:

  private def scenario(agentTemplate: Option[String], observations: List[ObservationConfig]) =
    Scenario(
      name = "prompt",
      description = "built-in agent prompt",
      participants = Map(
        "end_user" -> ParticipantConfig("end_user", ParticipantType.Simulated),
        "supervisor" -> ParticipantConfig("supervisor", ParticipantType.Simulated),
        "agent" -> ParticipantConfig("agent", ParticipantType.Evaluated, template = agentTemplate)
      ),
      conversations = List(
        ConversationConfig("support_chat", List("end_user", "agent"), Some("end_user")),
        ConversationConfig("supervisor_guidance", List("supervisor"))
      ),
      observations = observations
    )

  private val observesGuidance = List(ObservationConfig("agent", List("supervisor_guidance")))

  test("the evaluated participant's template is the built-in agent's system prompt") {
    val prompt = Main.agentSystemPrompt(scenario(Some("  You are the hotel's agent.\n"), Nil))
    assert(prompt == "You are the hotel's agent.")
  }

  test("an agent that observes a conversation gets the direct prompt, not the assist one") {
    // #43's agent talks to the customer and observes a private supervisor channel. Guessing from
    // "has observations" gave it the assist prompt: "You are NOT talking to the customer".
    val prompt = Main.agentSystemPrompt(scenario(None, observesGuidance))
    assert(prompt == Main.DefaultAgentSystemPrompt)
    assert(!prompt.contains("NOT talking to the customer"))
  }

  test("a blank template falls back to the default prompt") {
    List("", "  \n", " \u200b").foreach { blank =>
      val prompt = Main.agentSystemPrompt(scenario(Some(blank), observesGuidance))
      assert(prompt == Main.DefaultAgentSystemPrompt, blank)
    }
  }

  test("the bundled assist scenario keeps the assist prompt, without the [NO_ACTION] rule") {
    // ClaudeAgent adds the rule itself on steps where silence is allowed.
    val loaded = ScenarioLoader.load(Path.of("scenarios/hotel_cancellation_assist.yaml"))
    val prompt = Main.agentSystemPrompt(loaded.fold(e => fail(e), identity))
    assert(prompt.contains("You are NOT talking to the customer directly"))
    assert(!prompt.contains(Signals.NoAction))
  }

  test("a bundled scenario without an agent template gets the default prompt") {
    val loaded = ScenarioLoader.load(Path.of("scenarios/reschedule_flight.yaml"))
    assert(
      Main.agentSystemPrompt(loaded.fold(e => fail(e), identity)) == Main.DefaultAgentSystemPrompt
    )
  }

  test("the evaluated participant's persona and goal follow the default prompt when set") {
    def withPersona(persona: String, goal: String, template: Option[String] = None) =
      val base = scenario(template, Nil)
      Main.agentSystemPrompt(
        base.copy(participants =
          base.participants.updated(
            "agent",
            base.participants("agent").copy(persona = persona, goal = goal)
          )
        )
      )
    assert(
      withPersona(" A calm hotel agent\n", "Resolve the cancellation") ==
        s"${Main.DefaultAgentSystemPrompt}\n\nYour persona: A calm hotel agent\n\n" +
        "Your goal: Resolve the cancellation"
    )
    assert(
      withPersona("", "Resolve the cancellation") ==
        s"${Main.DefaultAgentSystemPrompt}\n\nYour goal: Resolve the cancellation"
    )
    assert(withPersona("  ", "\u200b") == Main.DefaultAgentSystemPrompt)
    // A template replaces everything, as it does for a simulated participant.
    assert(
      withPersona("A calm hotel agent", "Resolve it", Some("You coach the rep.")) ==
        "You coach the rep."
    )
  }

  test("a blank endpoint in a scenario built in code is no endpoint") {
    // The loader drops a blank endpoint, but a scenario built in code doesn't go through it.
    def withEndpoint(endpoint: Option[String]) =
      val base = scenario(None, Nil)
      base.copy(participants =
        base.participants.updated("agent", base.participants("agent").copy(endpoint = endpoint))
      )
    List("", "   ", " \u200b").foreach { blank =>
      assert(Main.remoteEndpoint(withEndpoint(Some(blank))).isEmpty, blank)
    }
    assert(
      Main
        .remoteEndpoint(withEndpoint(Some(" http://localhost:8080\n")))
        .contains(
          "http://localhost:8080"
        )
    )
  }
