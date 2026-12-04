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

import java.util.concurrent.{CompletableFuture, CompletionStage, LinkedBlockingQueue, TimeUnit}

import scala.concurrent.duration.*

import io.circe.Json
import io.circe.syntax.*
import org.apache.pekko.actor.testkit.typed.scaladsl.{ActorTestKit, FishingOutcomes, TestProbe}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import com.salesforce.spearhead.evalon.llm.{Llm, LlmRequest, LlmResponse, LlmToolCall}
import com.salesforce.spearhead.evalon.model.*

class SimulatedParticipantTest extends AnyFunSuite with BeforeAndAfterAll:

  private val testKit = ActorTestKit()

  override def afterAll(): Unit = testKit.shutdownTestKit()

  /** One LLM call made by the participant, completed by the test via `reply`. */
  private case class LlmCall(request: LlmRequest):
    val result: CompletableFuture[LlmResponse] = CompletableFuture()
    def reply(calls: LlmToolCall*): Unit = result.complete(LlmResponse("", calls.toList))
    def replyText(text: String): Unit = result.complete(LlmResponse(text, Nil))
    def timeline: String = request.messages.map(_.content).mkString("\n")
    def offered: List[String] =
      request.tools
        .find(_.name == "send_message")
        .flatMap(
          _.inputSchema.hcursor
            .downField("properties")
            .downField("conversation")
            .get[List[String]]("enum")
            .toOption
        )
        .getOrElse(Nil)

  /** An LLM whose calls block until the test completes them. */
  private class ControlledLlm extends Llm:
    val calls = LinkedBlockingQueue[LlmCall]()
    def complete(request: LlmRequest): CompletionStage[LlmResponse] =
      val call = LlmCall(request)
      calls.put(call)
      call.result

    def nextCall(): LlmCall =
      val call = calls.poll(5, TimeUnit.SECONDS)
      assert(call != null, "expected another LLM call")
      call

    def assertNoMoreCalls(): Unit =
      assert(calls.poll(200, TimeUnit.MILLISECONDS) == null, "no further LLM calls expected")

  private def send(conversation: String, text: String) =
    LlmToolCall(
      "send_message",
      Json.obj("conversation" -> conversation.asJson, "text" -> text.asJson)
    )

  private val end = LlmToolCall("end_conversation", Json.obj())

  private val conversations = Map(
    "support_chat" -> ConversationConfig("support_chat", List("end_user", "rep")),
    "agent_assist" -> ConversationConfig("agent_assist", List("agent", "rep"))
  )

  /** The next response the rep sends the runner, skipping its idle reports. */
  private def expectResponse(runner: TestProbe[ScenarioRunner.Command]) =
    runner.fishForMessagePF(5.seconds) {
      case _: ScenarioRunner.Idle => FishingOutcomes.continueAndIgnore
      case _: ScenarioRunner.ParticipantResponse => FishingOutcomes.complete
    } match
      case List(r: ScenarioRunner.ParticipantResponse) => r
      case other => fail(s"expected one response, got $other")

  private def expectSent(
      runner: TestProbe[ScenarioRunner.Command],
      conversation: String,
      text: String
  ) =
    val response = expectResponse(runner)
    assert(response.conversation == conversation)
    assert(response.action == Action.Send(Message("rep", text)))

  /** Expect the rep to report idle with nothing sent before it. */
  private def expectIdle(runner: TestProbe[ScenarioRunner.Command]) =
    runner.fishForMessagePF(5.seconds) {
      case _: ScenarioRunner.Idle => FishingOutcomes.complete
      case other => FishingOutcomes.fail(s"expected idle, got $other")
    }

  private def spawnRep(
      llm: Llm,
      config: ParticipantConfig = ParticipantConfig("rep"),
      convs: Map[String, ConversationConfig] = conversations
  ) =
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val rep = testKit.spawn(SimulatedParticipant(config, llm, runner.ref, convs))
    expectIdle(runner) // the start report
    (rep, runner)

  /**
   * A supervisor who observes the customer's chat with the agent, and whose guidance conversation
   * has no other member: the agent reads it by observing it.
   */
  private val supervised = Map(
    "support_chat" -> ConversationConfig("support_chat", List("end_user", "agent")),
    "supervisor_guidance" -> ConversationConfig("supervisor_guidance", List("supervisor"))
  )

  /** Who observes which conversation in [[supervised]]: as in the bundled scenario. */
  private val supervisedObservers =
    Map("support_chat" -> List("supervisor"), "supervisor_guidance" -> List("agent"))

  private def spawnSupervisor(
      llm: Llm,
      observes: Set[String] = Set("support_chat"),
      config: ParticipantConfig = ParticipantConfig("supervisor")
  ) =
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val supervisor = testKit.spawn(
      SimulatedParticipant(config, llm, runner.ref, supervised, observes, supervisedObservers)
    )
    expectIdle(runner)
    (supervisor, runner)

  private def expectGuidance(runner: TestProbe[ScenarioRunner.Command], text: String) =
    val response = expectResponse(runner)
    assert(response.conversation == "supervisor_guidance")
    assert(response.action == Action.Send(Message("supervisor", text)))

  private def observed(sender: String, text: String) =
    Participant.ReceiveObserved(Message(sender, text), "support_chat")

  test("one turn can answer the agent and ask the customer") {
    // The SRA stall: the agent asks for something only the customer can give. The rep must be
    // able to acknowledge the agent and ask the customer in the same turn.
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(
      Message("agent", "Please confirm their email."),
      "agent_assist"
    )
    val turn = llm.nextCall()
    assert(turn.offered.toSet == Set("support_chat", "agent_assist"))
    turn.reply(
      send("agent_assist", "Let me ask the customer for that."),
      send("support_chat", "Could you confirm the email on the order?")
    )
    expectSent(runner, "agent_assist", "Let me ask the customer for that.")
    expectSent(runner, "support_chat", "Could you confirm the email on the order?")
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("the prompt shows every conversation in one timeline, with new lines marked") {
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "I want to cancel"), "support_chat")
    llm.nextCall().reply(send("support_chat", "Sure, one moment."))
    expectSent(runner, "support_chat", "Sure, one moment.")
    expectIdle(runner)

    rep ! Participant.ReceiveMessage(Message("agent", "Free cancellation applies."), "agent_assist")
    val timeline = llm.nextCall().timeline
    assert(timeline.contains("[end_user in support_chat]: I want to cancel"))
    assert(timeline.contains("[you in support_chat]: Sure, one moment."))
    assert(timeline.contains("(new) [agent in agent_assist]: Free cancellation applies."))
    assert(!timeline.contains("(new) [end_user"), "seen lines aren't marked new")
  }

  test("a message arriving during generation gets another turn that sees it") {
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "I want to cancel"), "support_chat")
    val first = llm.nextCall()
    rep ! Participant.ReceiveMessage(Message("agent", "Booking HTL-9012 found."), "agent_assist")
    first.reply(send("support_chat", "Sure, one moment."))
    expectSent(runner, "support_chat", "Sure, one moment.")

    val second = llm.nextCall()
    assert(second.timeline.contains("(new) [agent in agent_assist]: Booking HTL-9012 found."))
    // The first turn's reply precedes nothing it couldn't see: it's in the timeline as the rep's.
    assert(second.timeline.contains("[you in support_chat]: Sure, one moment."))
    second.reply()
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("no tool call is silence, and the participant's own messages don't trigger a turn") {
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("agent", "Nothing new."), "agent_assist")
    llm.nextCall().replyText("I'll stay quiet.") // text outside tool calls is not posted
    expectIdle(runner)

    rep ! Participant.ReceiveMessage(Message("end_user", "Hello?"), "support_chat")
    llm.nextCall().reply(send("support_chat", "Hi!"))
    expectSent(runner, "support_chat", "Hi!")
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("end_conversation ends the run, in the conversation spoken in last") {
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "Thanks, bye!"), "support_chat")
    llm.nextCall().reply(send("support_chat", "Goodbye!"), end, send("support_chat", "dropped"))
    expectSent(runner, "support_chat", "Goodbye!")
    val ending = expectResponse(runner)
    assert(ending.conversation == "support_chat")
    assert(ending.action == Action.End)
    expectIdle(runner)
  }

  test("an invalid tool call is retried once with the problem, then sent") {
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "Hi"), "support_chat")
    llm.nextCall().reply(send("customer_chat", "Hello!"))
    val retry = llm.nextCall()
    assert(retry.timeline.contains("rejected and nothing was sent"))
    assert(retry.timeline.contains("customer_chat"))
    retry.reply(send("support_chat", "Hello!"))
    expectSent(runner, "support_chat", "Hello!")
  }

  test("an invalid tool call after the retry fails the run") {
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "Hi"), "support_chat")
    llm.nextCall().reply(LlmToolCall("wave", Json.obj()))
    llm.nextCall().reply(send("support_chat", "  "))
    val failed = runner.fishForMessagePF(5.seconds) {
      case _: ScenarioRunner.Idle => FishingOutcomes.continueAndIgnore
      case _: ScenarioRunner.ParticipantFailed => FishingOutcomes.complete
    }
    failed match
      case List(ScenarioRunner.ParticipantFailed("rep", cause)) =>
        assert(cause.getMessage.contains("non-empty text"))
      case other => fail(s"expected a failure, got $other")
  }

  test("a conversation isn't offered until its initiator has spoken") {
    val initiated = conversations.updated(
      "support_chat",
      ConversationConfig("support_chat", List("end_user", "rep"), initiatedBy = Some("end_user"))
    )
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm, convs = initiated)

    rep ! Participant.ReceiveMessage(Message("agent", "Ready when you are."), "agent_assist")
    val before = llm.nextCall()
    assert(before.offered == List("agent_assist"))
    assert(before.request.system.contains("not started yet"))
    before.reply()
    expectIdle(runner)

    rep ! Participant.ReceiveMessage(Message("end_user", "Hi"), "support_chat")
    assert(llm.nextCall().offered.toSet == Set("support_chat", "agent_assist"))
  }

  test("a templated participant still gets the harness instructions and tools") {
    val template = "You are Sam, a support rep. Follow the assistant's guidance."
    val llm = ControlledLlm()
    val (rep, _) = spawnRep(llm, ParticipantConfig("rep", template = Some(template)))

    rep ! Participant.ReceiveMessage(Message("agent", "Ask for their email."), "agent_assist")
    val prompt = llm.nextCall().request.system
    assert(prompt.startsWith(template))
    assert(prompt.contains("- \"agent_assist\" with: agent"))
    assert(prompt.contains("- \"support_chat\" with: end_user"))
    assert(prompt.contains("call send_message"), s"in:\n$prompt")
    assert(prompt.contains("end_conversation ONLY"))
  }

  test("a blank template in a config built in code keeps the role-play prompt") {
    // The loader drops a blank template, but a config built in code doesn't go through it.
    List("", "  \n", " \u200b").foreach { blank =>
      val llm = ControlledLlm()
      val config = ParticipantConfig("rep", persona = "Sam, a support rep", template = Some(blank))
      val (rep, _) = spawnRep(llm, config)
      rep ! Participant.ReceiveMessage(Message("agent", "Ask for their email."), "agent_assist")
      val prompt = llm.nextCall().request.system
      assert(prompt.contains("Your persona: Sam, a support rep"), blank)
      testKit.stop(rep)
    }
  }

  private val repInitiates = conversations.updated(
    "support_chat",
    ConversationConfig("support_chat", List("end_user", "rep"), initiatedBy = Some("rep"))
  )

  test("the kickoff turn offers only the conversation being opened") {
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm, convs = repInitiates)

    rep ! Participant.Kickoff("support_chat")
    val opening = llm.nextCall()
    assert(opening.offered == List("support_chat"))
    opening.reply(send("support_chat", "Hi, how can I help?"))
    expectSent(runner, "support_chat", "Hi, how can I help?")
    expectIdle(runner)

    // Once opened, later turns offer every conversation again.
    rep ! Participant.ReceiveMessage(Message("agent", "I'm here to help."), "agent_assist")
    assert(llm.nextCall().offered.toSet == Set("support_chat", "agent_assist"))
  }

  test("a message that arrives with the kickoff gets its own turn after the opening") {
    // With a thinking delay, the agent's message joins the kickoff in one turn. That turn may only
    // open support_chat, so the agent's message must not be left as seen but unanswered.
    val llm = ControlledLlm()
    val fast = ParticipantConfig("rep", responseSpeed = Some(ResponseSpeed.Fast))
    val (rep, runner) = spawnRep(llm, fast, repInitiates)

    rep ! Participant.Kickoff("support_chat")
    rep ! Participant.ReceiveMessage(Message("agent", "Ask for the order number."), "agent_assist")
    val opening = llm.nextCall()
    assert(opening.offered == List("support_chat"))
    opening.reply(send("support_chat", "Hi, how can I help?"))
    expectSent(runner, "support_chat", "Hi, how can I help?")

    val followUp = llm.calls.poll(6, java.util.concurrent.TimeUnit.SECONDS)
    assert(followUp != null, "expected a turn for the agent's message")
    assert(followUp.offered.toSet == Set("support_chat", "agent_assist"))
  }

  test("an invalid call after end_conversation doesn't cancel the ending") {
    // Calls after end_conversation are dropped unrun, so they mustn't be validated either.
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "Thanks, bye!"), "support_chat")
    llm.nextCall().reply(send("support_chat", "Goodbye!"), end, send("customer_chat", "oops"))
    expectSent(runner, "support_chat", "Goodbye!")
    assert(expectResponse(runner).action == Action.End)
    llm.assertNoMoreCalls()
  }

  test("the factory requires the conversations") {
    // Without them the participant could never post: it would be silent for the whole run.
    assertDoesNotCompile(
      "SimulatedParticipant(ParticipantConfig(\"rep\"), ControlledLlm(), " +
        "testKit.createTestProbe[ScenarioRunner.Command]().ref)"
    )
  }

  test("a null tool call from a custom client fails the run instead of crashing the actor") {
    // What a Java client produces with a list holding a null. A broken client, not a model mistake.
    val llm: Llm = _ =>
      val calls = java.util.ArrayList[LlmToolCall]()
      calls.add(null)
      CompletableFuture.completedFuture(LlmResponse.of("", calls))
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "Hi"), "support_chat")
    val failed = runner.fishForMessagePF(5.seconds) {
      case _: ScenarioRunner.Idle => FishingOutcomes.continueAndIgnore
      case _: ScenarioRunner.ParticipantFailed => FishingOutcomes.complete
    }
    failed match
      case List(ScenarioRunner.ParticipantFailed("rep", cause)) =>
        assert(cause.isInstanceOf[NullPointerException])
      case other => fail(s"expected a failure, got $other")
  }

  test("two kickoffs that arrive together get one opening turn each") {
    // With a thinking delay both kickoffs land before the first turn. Each conversation must still
    // be opened in its own turn, offered alone, so neither opening line can go to the wrong one.
    val bothInitiated = Map(
      "support_chat" -> ConversationConfig(
        "support_chat",
        List("end_user", "rep"),
        initiatedBy = Some("rep")
      ),
      "agent_assist" -> ConversationConfig(
        "agent_assist",
        List("agent", "rep"),
        initiatedBy = Some("rep")
      )
    )
    val llm = ControlledLlm()
    val fast = ParticipantConfig("rep", responseSpeed = Some(ResponseSpeed.Fast))
    val (rep, runner) = spawnRep(llm, fast, bothInitiated)

    rep ! Participant.Kickoff("support_chat")
    rep ! Participant.Kickoff("agent_assist")

    val first = llm.nextCall()
    assert(first.offered.size == 1)
    val firstConv = first.offered.head
    first.reply(send(firstConv, s"Opening $firstConv"))
    expectSent(runner, firstConv, s"Opening $firstConv")

    val second = llm.calls.poll(6, java.util.concurrent.TimeUnit.SECONDS)
    assert(second != null, "expected an opening turn for the other conversation")
    val otherConv = Set("support_chat", "agent_assist") - firstConv
    assert(second.offered.toSet == otherConv)
    assert(second.timeline.contains(s"Open \"${otherConv.head}\" now"))
    second.reply(send(otherConv.head, "Hello"))
    expectSent(runner, otherConv.head, "Hello")
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("silence on an opening turn still marks that kickoff seen") {
    // Otherwise the unseen kickoff would trigger turn after turn.
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm, convs = repInitiates)

    rep ! Participant.Kickoff("support_chat")
    llm.nextCall().reply()
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("a message from a participant named system is not a kickoff") {
    val withSystem = conversations.updated(
      "agent_assist",
      ConversationConfig("agent_assist", List("system", "rep"))
    )
    val llm = ControlledLlm()
    val (rep, _) = spawnRep(llm, convs = withSystem)

    rep ! Participant.ReceiveMessage(
      Message("system", "Ticket 42 is assigned to you."),
      "agent_assist"
    )
    val turn = llm.nextCall()
    assert(turn.offered.toSet == Set("support_chat", "agent_assist"))
    assert(!turn.timeline.contains("Open \""))
  }

  test("end_conversation with arguments that aren't a JSON object is retried, not obeyed") {
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "Thanks, bye!"), "support_chat")
    llm.nextCall().reply(LlmToolCall.of("end_conversation", "null"))
    val retry = llm.nextCall()
    assert(retry.timeline.contains("end_conversation"))
    retry.reply(send("support_chat", "Goodbye!"))
    expectSent(runner, "support_chat", "Goodbye!")
  }

  test("an opening turn describes the other conversations as they really are") {
    val bothInitiated = Map(
      "support_chat" -> ConversationConfig(
        "support_chat",
        List("end_user", "rep"),
        initiatedBy = Some("rep")
      ),
      "agent_assist" -> ConversationConfig(
        "agent_assist",
        List("agent", "rep"),
        initiatedBy = Some("rep")
      )
    )
    val llm = ControlledLlm()
    val (rep, runner) = spawnRep(llm, convs = bothInitiated)

    rep ! Participant.Kickoff("support_chat")
    val first = llm.nextCall()
    // agent_assist is the rep's to open, not waiting on someone else.
    assert(
      first.request.system.contains("- \"agent_assist\" with: agent (not started yet: you open it)")
    )
    first.reply(send("support_chat", "Hi, how can I help?"))
    expectSent(runner, "support_chat", "Hi, how can I help?")
    expectIdle(runner)

    rep ! Participant.Kickoff("agent_assist")
    val second = llm.nextCall().request.system
    // support_chat was opened last turn, so it has started.
    assert(second.contains("- \"support_chat\" with: end_user\n"), s"in:\n$second")
  }

  test("an observed message prompts a turn, shown as observed and never offered as a target") {
    val llm = ControlledLlm()
    val (supervisor, runner) = spawnSupervisor(llm)

    supervisor ! observed("end_user", "The hotel moved my booking without asking.")
    val turn = llm.nextCall()
    assert(turn.offered == List("supervisor_guidance"))
    assert(
      turn.timeline.contains(
        "(new) [end_user in support_chat, observed]: The hotel moved my booking without asking."
      ),
      turn.timeline
    )
    val system = turn.request.system
    assert(system.contains("You also observe these conversations."), system)
    assert(system.contains("- \"support_chat\" between: end_user, agent"), system)
    assert(system.contains("you can't post there"), system)
    // The agent reads the guidance: the prompt must not tell the supervisor otherwise.
    assert(
      system.contains("- \"supervisor_guidance\" (no other members) observed by: agent\n"),
      system
    )
    assert(!system.contains("what you write elsewhere"), system)
    // Nor the tool: the agent reads the guidance, so it isn't only for the conversation's members.
    val sendTool = turn.request.tools.find(_.name == "send_message").get
    assert(
      sendTool.description == "Send a message in one of your conversations. Call it once per message."
    )
    assert(system.contains("reaches the participants of that conversation and anyone"), system)
    assert(system.contains("when something new appears in what you observe"), system)

    turn.reply(send("supervisor_guidance", "Waive the fee: the move was ours."))
    expectGuidance(runner, "Waive the fee: the move was ours.")
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("an observed event prompts a turn, with its name and data") {
    val llm = ControlledLlm()
    val (supervisor, runner) = spawnSupervisor(llm, observes = Set("support_chat", "bookings"))

    supervisor ! Participant.ReceiveEvents(
      List(Event("booking_moved", Map("booking_ref" -> "HTL-9012".asJson)))
    )
    val turn = llm.nextCall()
    assert(
      turn.timeline.contains("""(new) [event booking_moved]: {"booking_ref":"HTL-9012"}"""),
      turn.timeline
    )
    assert(turn.request.system.contains("events you observe are tagged [event name]"))
    turn.reply()
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("silence on an observation goes idle, and the observation doesn't prompt another turn") {
    val llm = ControlledLlm()
    val (supervisor, runner) = spawnSupervisor(llm)

    supervisor ! observed("agent", "Let me look that up.")
    llm.nextCall().reply()
    expectIdle(runner)
    llm.assertNoMoreCalls()

    // The next turn shows it as seen.
    supervisor ! observed("end_user", "It's HTL-9012.")
    val next = llm.nextCall().timeline
    assert(next.contains("[agent in support_chat, observed]: Let me look that up."))
    assert(!next.contains("(new) [agent"), next)
    assert(next.contains("(new) [end_user in support_chat, observed]: It's HTL-9012."))
  }

  test("observations during thinking join the turn they delayed") {
    val llm = ControlledLlm()
    val fast = ParticipantConfig("supervisor", responseSpeed = Some(ResponseSpeed.Fast))
    val (supervisor, runner) = spawnSupervisor(llm, config = fast)

    supervisor ! observed("end_user", "The hotel moved my booking.")
    supervisor ! observed("agent", "I can cancel with an 80% refund.")
    val turn = llm.calls.poll(6, TimeUnit.SECONDS)
    assert(turn != null, "expected a turn once thinking ends")
    assert(turn.timeline.contains("(new) [end_user in support_chat, observed]"), turn.timeline)
    assert(turn.timeline.contains("(new) [agent in support_chat, observed]"), turn.timeline)
    turn.reply()
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("an observation during generation gets another turn that sees it") {
    val llm = ControlledLlm()
    val (supervisor, runner) = spawnSupervisor(llm)

    supervisor ! observed("end_user", "The hotel moved my booking.")
    val first = llm.nextCall()
    supervisor ! observed("agent", "I can cancel with an 80% refund.")
    first.reply()

    val second = llm.nextCall()
    assert(
      second.timeline.contains(
        "(new) [agent in support_chat, observed]: I can cancel with an 80% refund."
      ),
      second.timeline
    )
    assert(!second.timeline.contains("(new) [end_user"), second.timeline)
    second.reply(send("supervisor_guidance", "Waive the fee."))
    expectGuidance(runner, "Waive the fee.")
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }

  test("end_conversation after observations ends in the participant's own conversation") {
    // A supervisor who also talks with a manager may end the run, but never in what it observes.
    val llm = ControlledLlm()
    val withManager = supervised.updated(
      "escalations",
      ConversationConfig("escalations", List("supervisor", "manager"))
    )
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val supervisor = testKit.spawn(
      SimulatedParticipant(
        ParticipantConfig("supervisor"),
        llm,
        runner.ref,
        withManager,
        Set("support_chat")
      )
    )
    expectIdle(runner)

    supervisor ! Participant.ReceiveMessage(Message("manager", "Handled?"), "escalations")
    llm.nextCall().reply(send("escalations", "Yes."))
    expectResponse(runner)
    expectIdle(runner)
    supervisor ! observed("end_user", "Thanks, that's all.")
    llm.nextCall().reply(end)
    val ending = expectResponse(runner)
    assert(ending.conversation == "escalations")
    assert(ending.action == Action.End)
  }

  test("end_conversation on a first, observed delivery ends in a conversation it may post in") {
    // Nothing said yet in its own conversations, so the last one spoken in can't decide. The
    // alphabetically first one waits for the manager to open it; only "desk" is open.
    val llm = ControlledLlm()
    val convs = Map(
      "approvals" -> ConversationConfig(
        "approvals",
        List("supervisor", "manager"),
        Some("manager")
      ),
      "desk" -> ConversationConfig("desk", List("supervisor", "agent")),
      "support_chat" -> ConversationConfig("support_chat", List("end_user", "agent"))
    )
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val supervisor = testKit.spawn(
      SimulatedParticipant(
        ParticipantConfig("supervisor"),
        llm,
        runner.ref,
        convs,
        Set("support_chat")
      )
    )
    expectIdle(runner)

    supervisor ! observed("end_user", "Thanks, that's all.")
    val turn = llm.nextCall()
    assert(turn.offered == List("desk"))
    turn.reply(end)
    val ending = expectResponse(runner)
    assert(ending.conversation == "desk")
    assert(ending.action == Action.End)
  }

  test("a participant with no one to talk to isn't offered end_conversation") {
    // The supervisor's only conversation has no other member: ending would end the customer's chat.
    val llm = ControlledLlm()
    val (supervisor, runner) = spawnSupervisor(llm)

    supervisor ! observed("end_user", "Thanks, that's all.")
    val turn = llm.nextCall()
    assert(turn.request.tools.map(_.name) == List("send_message"))
    assert(!turn.request.system.contains("end_conversation"), turn.request.system)
    turn.reply()
    expectIdle(runner)
  }

  test("an end_conversation that wasn't offered is retried, then fails the run, never ends it") {
    val llm = ControlledLlm()
    val (supervisor, runner) = spawnSupervisor(llm)

    supervisor ! observed("end_user", "Thanks, that's all.")
    // A send before it is rejected with it: the turn is retried as a whole.
    llm.nextCall().reply(send("supervisor_guidance", "Done here."), end)
    val retry = llm.nextCall()
    assert(retry.timeline.contains("end_conversation isn't available to you"), retry.timeline)
    retry.reply(end)
    runner.fishForMessagePF(5.seconds) {
      case _: ScenarioRunner.Idle => FishingOutcomes.continueAndIgnore
      case _: ScenarioRunner.ParticipantFailed => FishingOutcomes.complete
      case other => FishingOutcomes.fail(s"expected a failure, got $other")
    }
  }

  test("observers of a conversation with other members stay unnamed") {
    // A customer whose chat the agent observes isn't told an agent is watching.
    val llm = ControlledLlm()
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val observers = Map("support_chat" -> List("agent"))
    val rep = testKit.spawn(
      SimulatedParticipant(
        ParticipantConfig("rep"),
        llm,
        runner.ref,
        conversations,
        Set(),
        observers
      )
    )
    expectIdle(runner)

    rep ! Participant.ReceiveMessage(Message("end_user", "Hi"), "support_chat")
    val system = llm.nextCall().request.system
    assert(system.contains("- \"support_chat\" with: end_user\n"), system)
    assert(!system.contains("observ"), system)
    assert(system.contains("A message reaches only the participants of that conversation"), system)
  }

  test("a conversation with no other members and no observers says so") {
    // The supervised setup, but with no one observing the guidance.
    val llm = ControlledLlm()
    val runner = testKit.createTestProbe[ScenarioRunner.Command]()
    val supervisor = testKit.spawn(
      SimulatedParticipant(
        ParticipantConfig("supervisor"),
        llm,
        runner.ref,
        supervised,
        Set("support_chat"),
        Map("support_chat" -> List("supervisor"))
      )
    )
    expectIdle(runner)

    supervisor ! observed("end_user", "Hi")
    val system = llm.nextCall().request.system
    assert(
      system.contains("- \"supervisor_guidance\" (no other members, and no one observes it)\n"),
      system
    )
  }

  test("a participant that observes nothing keeps the original wording") {
    val llm = ControlledLlm()
    val (rep, _) = spawnRep(llm)

    rep ! Participant.ReceiveMessage(Message("end_user", "Hi"), "support_chat")
    val system = llm.nextCall().request.system
    assert(system.contains("get another turn when someone writes to you. Text outside"), system)
    assert(!system.contains("observe"), system)
  }

  test("the same message twice in one turn is sent once") {
    // Seen live: the supervisor's guidance posted twice, back to back.
    val llm = ControlledLlm()
    val (supervisor, runner) = spawnSupervisor(llm)

    supervisor ! observed("end_user", "The hotel moved my booking.")
    llm
      .nextCall()
      .reply(
        send("supervisor_guidance", "Waive the fee."),
        send("supervisor_guidance", "Waive the fee."),
        send("supervisor_guidance", "Full refund.")
      )
    expectGuidance(runner, "Waive the fee.")
    expectGuidance(runner, "Full refund.")
    expectIdle(runner)
    llm.assertNoMoreCalls()
  }
