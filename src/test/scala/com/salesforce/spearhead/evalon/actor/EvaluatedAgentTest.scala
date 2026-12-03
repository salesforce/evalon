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

package com.salesforce.spearhead.evalon.actor

import java.util.concurrent.{LinkedBlockingQueue, TimeUnit}

import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}

import io.circe.Json
import io.circe.syntax.*
import org.apache.pekko.actor.testkit.typed.scaladsl.{ActorTestKit, FishingOutcomes, TestProbe}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import com.salesforce.spearhead.evalon.agent.{Agent, AgentStep}
import com.salesforce.spearhead.evalon.model.*

class EvaluatedAgentTest extends AnyFunSuite with BeforeAndAfterAll:

  private val testKit = ActorTestKit()

  override def afterAll(): Unit = testKit.shutdownTestKit()

  /** One agent step invocation, completed by the test via `reply`. */
  private case class StepCall(
      history: List[HistoryEntry],
      events: List[Event],
      respondIn: String,
      addressed: Boolean,
      name: String
  ):
    val reply: Promise[Action] = Promise()

  /** An agent whose steps block until the test completes them. */
  private class ControlledAgent extends Agent:
    val calls = LinkedBlockingQueue[StepCall]()
    def step(request: AgentStep): Future[Action] =
      val call = StepCall(
        request.history,
        request.events,
        request.respondIn,
        request.addressed,
        request.name
      )
      calls.put(call)
      call.reply.future

    def nextCall(): StepCall =
      val call = calls.poll(5, TimeUnit.SECONDS)
      assert(call != null, "expected another agent step")
      call

  /** The next response the actor sends the runner, skipping its idle reports. */
  private def expectResponse(runner: TestProbe[ScenarioRunner.Command]) =
    runner.fishForMessagePF(5.seconds) {
      case _: ScenarioRunner.Idle => FishingOutcomes.continueAndIgnore
      case _: ScenarioRunner.ParticipantResponse => FishingOutcomes.complete
    }

  private def observed(conversation: String, sender: String, content: String) =
    Participant.ReceiveObserved(Message(sender, content), conversation)

  test("an observed message arriving mid-step triggers another step") {
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val agent = ControlledAgent()
    val actor = testKit.spawn(EvaluatedAgent(agent, runner.ref, "agent", "assist"))

    actor ! observed("chat", "end_user", "I want to cancel")
    val first = agent.nextCall()

    // Arrives while the first step is still in flight.
    actor ! observed("chat", "end_user", "Full refund please")
    first.reply.success(Action.send("agent", "Look up the booking"))
    expectResponse(runner)

    val second = agent.nextCall()
    assert(second.respondIn == "assist")
    assert(second.history.exists {
      case HistoryEntry.Turn("chat", "end_user", "Full refund please", _) => true
      case _ => false
    })

    second.reply.success(Action.send("agent", ""))
    expectResponse(runner)
    assert(agent.calls.poll(200, TimeUnit.MILLISECONDS) == null, "no further steps expected")
  }

  test("several observed messages mid-step coalesce into a single follow-up step") {
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val agent = ControlledAgent()
    val actor = testKit.spawn(EvaluatedAgent(agent, runner.ref, "agent", "assist"))

    actor ! observed("chat", "end_user", "hi")
    val first = agent.nextCall()

    actor ! observed("chat", "representative", "one moment")
    actor ! observed("chat", "end_user", "thanks")
    first.reply.success(Action.send("agent", ""))
    expectResponse(runner)

    val second = agent.nextCall()
    assert(second.history.count(_.isInstanceOf[HistoryEntry.Turn]) == 3)
    second.reply.success(Action.send("agent", ""))
    expectResponse(runner)
    assert(agent.calls.poll(200, TimeUnit.MILLISECONDS) == null, "no further steps expected")
  }

  test("outgoing sender matches participant identity while preserving trace and tool history") {
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val agent = ControlledAgent()
    val actor =
      testKit.spawn(EvaluatedAgent(agent, runner.ref, "assistant", "assist"))
    val trace = Some("trace".asJson)
    val tool = ToolInteraction(
      ToolCall("lookup", Map.empty),
      ToolResult("lookup", Map.empty, "found".asJson)
    )

    actor ! Participant.ReceiveMessage(Message("user", "hello"), "assist")
    agent.nextCall().reply.success(Action.send("remote-bot", "answer", List(tool), trace))
    val response = expectResponse(runner).last
    assert(
      response == ScenarioRunner.ParticipantResponse(
        "assistant",
        "assist",
        Action.send("assistant", "answer", List(tool), trace)
      )
    )

    actor ! Participant.ReceiveMessage(Message("user", "continue"), "assist")
    val next = agent.nextCall()
    // The step names the sender of the agent's own turns, so a stateless agent can find them.
    assert(next.name == "assistant")
    assert(
      next.history == List(
        HistoryEntry.Turn("assist", "user", "hello", None),
        HistoryEntry.ToolUse("assist", tool),
        HistoryEntry.Turn("assist", "assistant", "answer", trace),
        HistoryEntry.Turn("assist", "user", "continue", None)
      )
    )
    next.reply.success(Action.End)
    assert(
      expectResponse(runner).last == ScenarioRunner.ParticipantResponse(
        "assistant",
        "assist",
        Action.End
      )
    )
  }

  test("a kickoff reaches the agent as a kickoff entry, not as anyone's turn") {
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val agent = ControlledAgent()
    val actor = testKit.spawn(EvaluatedAgent(agent, runner.ref, "agent", "chat"))

    actor ! Participant.Kickoff("chat")
    val step = agent.nextCall()
    assert(step.respondIn == "chat")
    assert(step.addressed)
    assert(step.history == List(HistoryEntry.Kickoff("chat")))
  }

  test("an observed message keeps its trace in the agent's history") {
    // #25: the runner used to repack observed messages as an event without the trace.
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val agent = ControlledAgent()
    val actor = testKit.spawn(EvaluatedAgent(agent, runner.ref, "agent", "assist"))
    val trace = Json.obj("intent" -> "refund".asJson)

    actor ! Participant.ReceiveObserved(Message("representative", "Refunding", Some(trace)), "chat")
    val step = agent.nextCall()
    assert(
      step.history == List(HistoryEntry.Turn("chat", "representative", "Refunding", Some(trace)))
    )
    assert(step.events.isEmpty, "an observed message is history, not an event")
    assert(step.respondIn == "assist")
    assert(!step.addressed)
  }

  test("a step is addressed only when something was said to the agent in its own conversation") {
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val agent = ControlledAgent()
    val actor = testKit.spawn(EvaluatedAgent(agent, runner.ref, "agent", "chat"))
    def nextStep(): StepCall =
      val step = agent.nextCall()
      step.reply.success(Action.send("agent", ""))
      expectResponse(runner)
      step

    actor ! Participant.Kickoff("chat")
    assert(nextStep().addressed, "the kickoff")
    actor ! Participant.ReceiveMessage(Message("end_user", "My flight is delayed"), "chat")
    assert(nextStep().addressed, "a message in the agent's conversation")
    actor ! observed("guidance", "supervisor", "Offer a voucher")
    assert(!nextStep().addressed, "an observed message")
    actor ! Participant.ReceiveEvents(List(Event("flight_status", Map("delay" -> 90.asJson))))
    assert(!nextStep().addressed, "a source event")
    actor ! Participant.ReceiveEvents(List(ScenarioRunner.AllWaitingEvent))
    val allWaiting = nextStep()
    assert(!allWaiting.addressed, "all_waiting")
    assert(allWaiting.events.map(_.name) == List(Event.AllWaiting))
  }

  test("a step that follows deliveries made mid-step is addressed if any was to the agent") {
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val agent = ControlledAgent()
    val actor = testKit.spawn(EvaluatedAgent(agent, runner.ref, "agent", "chat"))

    // Only observed traffic and an event arrive mid-step: the follow-up step isn't addressed.
    actor ! observed("guidance", "supervisor", "Check the fare")
    val first = agent.nextCall()
    actor ! observed("guidance", "supervisor", "Offer a voucher")
    actor ! Participant.ReceiveEvents(List(Event("flight_status", Map("delay" -> 90.asJson))))
    first.reply.success(Action.send("agent", ""))
    expectResponse(runner)
    val second = agent.nextCall()
    assert(!second.addressed)

    // The customer writes while guidance also arrives: one follow-up step, addressed.
    actor ! observed("guidance", "supervisor", "Apologise first")
    actor ! Participant.ReceiveMessage(Message("end_user", "Any update?"), "chat")
    second.reply.success(Action.send("agent", ""))
    expectResponse(runner)
    val third = agent.nextCall()
    assert(third.respondIn == "chat")
    assert(third.addressed)

    // Being addressed is used up by that step: the next one, woken by an event, isn't.
    actor ! Participant.ReceiveEvents(List(Event("flight_status", Map("delay" -> 120.asJson))))
    third.reply.success(Action.send("agent", "Your flight is now 2 hours late."))
    expectResponse(runner)
    val fourth = agent.nextCall()
    assert(!fourth.addressed)
    fourth.reply.success(Action.send("agent", ""))
    expectResponse(runner)
    assert(agent.calls.poll(200, TimeUnit.MILLISECONDS) == null, "no further steps expected")
  }
