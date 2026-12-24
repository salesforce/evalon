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

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}
import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import com.salesforce.spearhead.evalon.actor.Participant
import com.salesforce.spearhead.evalon.agent.{Agent, AgentReply, AgentStep, SimpleAgent}
import com.salesforce.spearhead.evalon.llm.{Llm, TestLlm}
import com.salesforce.spearhead.evalon.model.*
import com.salesforce.spearhead.evalon.scenario.ScenarioLoader

class EvalonRunnerTest extends AnyFunSuite with BeforeAndAfterAll:

  private val system = EvalonRunner.newSystem("evalon-test")
  private val evalon = EvalonRunner(system)

  override def afterAll(): Unit =
    system.terminate()
    Await.ready(system.whenTerminated, 30.seconds)

  test("sequential runs reuse one caller-owned actor system") {
    val llm: Llm = TestLlm: (system, messages) =>
      val prompt = (system +: messages.map(_.content)).mkString("\n")
      val text =
        if prompt.contains("expert evaluator") then
          """{"passed":true,"score":1.0,"reasoning":"ok"}"""
        else Signals.End
      CompletableFuture.completedFuture(text)

    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val options = EvalonRunOptions()
      .withSimulationTimeout(Duration.ofSeconds(15))
      .withJudgeTimeout(Duration.ofSeconds(5))

    val first = evalon.runSimple(scenario("one"), agent, llm, options)
    val second = evalon.runSimple(scenario("two"), agent, llm, options)

    assert(first.getScenarioName == "one")
    assert(second.getScenarioName == "two")
    assert(first.getSummary == "ok")
    assert(second.getSummary == "ok")
  }

  test("AgentReply trace is attached to the send action") {
    import scala.concurrent.ExecutionContext.Implicits.global
    import io.circe.Json
    import io.circe.syntax.*

    val agent = SimpleAgent.toAgent(
      (_, _, _) =>
        CompletableFuture.completedFuture(AgentReply.send("hello", """{"intent":"greet"}""")),
      "agent"
    )
    Await.result(
      agent.step(AgentStep(Nil, Nil, "chat", addressed = true, name = "agent")),
      5.seconds
    ) match
      case Action.Send(msg, _) =>
        assert(msg.content == "hello")
        assert(msg.trace.contains(Json.obj("intent" -> "greet".asJson)))
      case other => fail(s"expected Send, got $other")
  }

  test("transcript JSON includes message trace") {
    import io.circe.Json
    import io.circe.syntax.*

    val transcript = Transcript().addMessage(
      sender = "agent",
      content = "hello",
      conversation = Some("chat"),
      trace = Some(Json.obj("intent" -> "greet".asJson))
    )
    val entry = transcript.toJson.asArray.get.head
    assert(entry.hcursor.get[String]("content").toOption.contains("hello"))
    assert(entry.hcursor.downField("trace").get[String]("intent").toOption.contains("greet"))
  }

  test("history turns expose trace to SimpleAgent") {
    import scala.concurrent.ExecutionContext.Implicits.global
    import io.circe.Json

    var captured: String = null
    val simple: SimpleAgent = (_, history, _) =>
      captured = history.get(0).getTrace.orElse(null)
      CompletableFuture.completedFuture(AgentReply.end())
    val agent = SimpleAgent.toAgent(simple, "agent")
    val history = List(
      HistoryEntry.Turn("chat", "end_user", "hi", Some(Json.obj("k" -> Json.fromString("v"))))
    )
    Await.result(
      agent.step(AgentStep(history, Nil, "chat", addressed = true, name = "agent")),
      5.seconds
    )
    assert(captured == """{"k":"v"}""")
  }

  test("the kickoff reaches SimpleAgent as a turn from system") {
    import scala.concurrent.ExecutionContext.Implicits.global

    var captured: List[(String, String)] = Nil
    val simple: SimpleAgent = (_, history, _) =>
      captured = history.asScala.toList.map(t => (t.getSender, t.getContent))
      CompletableFuture.completedFuture(AgentReply.end())
    val agent = SimpleAgent.toAgent(simple, "agent")
    Await.result(
      agent.step(
        AgentStep(List(HistoryEntry.Kickoff("chat")), Nil, "chat", addressed = true, name = "agent")
      ),
      5.seconds
    )
    assert(captured == List(("system", Participant.KickoffMessage.content)))
  }

  test("invalid AgentReply trace fails the step") {
    import scala.concurrent.ExecutionContext.Implicits.global

    val agent = SimpleAgent.toAgent(
      (_, _, _) => CompletableFuture.completedFuture(AgentReply.send("hello", "not-json")),
      "agent"
    )
    intercept[IllegalArgumentException] {
      Await.result(
        agent.step(AgentStep(Nil, Nil, "chat", addressed = true, name = "agent")),
        5.seconds
      )
    }
  }

  // A judge LLM that scores every run "ok", and drives the simulated user to say something
  // (so the evaluated agent actually gets a turn) rather than ending immediately.
  private val judgeAndChatLlm: Llm = TestLlm: (system, messages) =>
    val prompt = (system +: messages.map(_.content)).mkString("\n")
    val text =
      if prompt.contains("expert evaluator") then """{"passed":true,"reasoning":"ok"}"""
      else "I need help with my order."
    CompletableFuture.completedFuture(text)

  private val failFastOptions = EvalonRunOptions()
    .withSimulationTimeout(Duration.ofSeconds(15))
    .withJudgeTimeout(Duration.ofSeconds(5))

  test("agent step returning null fails the run instead of being swallowed") {
    val agent: SimpleAgent = (_, _, _) => null
    val ex = intercept[AgentStepFailedException] {
      evalon.runSimple(scenario("null-step"), agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getCause.isInstanceOf[NullPointerException])
  }

  test("agent step throwing fails the run") {
    val agent: SimpleAgent = (_, _, _) => throw new IllegalStateException("boom")
    val ex = intercept[AgentStepFailedException] {
      evalon.runSimple(scenario("throwing-step"), agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getCause.getMessage == "boom")
  }

  test("agent step completing exceptionally fails the run") {
    val agent: SimpleAgent =
      (_, _, _) => CompletableFuture.failedFuture[AgentReply](new IllegalStateException("boom"))
    val ex = intercept[AgentStepFailedException] {
      evalon.runSimple(scenario("failed-stage"), agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getCause.getMessage == "boom")
  }

  test("a successful non-empty send is recorded and the run is scored") {
    val calls = new AtomicInteger()
    val agent: SimpleAgent = (_, _, _) =>
      val reply =
        if calls.getAndIncrement() == 0 then AgentReply.send("Here is your answer.")
        else AgentReply.end()
      CompletableFuture.completedFuture(reply)

    val result = evalon.runSimple(scenario("send"), agent, judgeAndChatLlm, failFastOptions)

    assert(result.getSummary == "ok")
    assert(result.scalaTranscript.messages.exists { m =>
      m.sender == "agent" && m.content == "Here is your answer."
    })
  }

  test("a mismatched raw sender is normalized in the transcript without self-delivery") {
    val histories = new java.util.concurrent.ConcurrentLinkedQueue[List[HistoryEntry]]()
    val calls = new AtomicInteger()
    val agent = new Agent:
      def step(request: AgentStep): Future[Action] =
        histories.add(request.history)
        Future.successful(
          if calls.getAndIncrement() == 0 then Action.send("remote-bot", "unique answer")
          else Action.End
        )

    val result =
      evalon.run(scenario("sender-normalization"), agent, judgeAndChatLlm, failFastOptions)
    val answers = result.scalaTranscript.messages.filter(_.content == "unique answer")
    assert(answers.size == 1)
    assert(answers.head.sender == "agent")
    histories.poll()
    val followup = histories.poll()
    assert(followup != null)
    assert(followup.collect { case HistoryEntry.Turn(_, sender, "unique answer", _) =>
      sender
    } == List("agent"))
  }

  test("a successful empty send is treated as silence, not an agent failure") {
    // Empty content is a real "say nothing": it must not become AgentStepFailedException.
    // With nothing delivered, the conversation stalls, so the run ends as idle and is scored.
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.send(""))
    val result = evalon.runSimple(scenario("empty-send"), agent, judgeAndChatLlm, failFastOptions)
    assert(result.getStopReason == StopReason.Idle)
    assert(result.getSummary == "ok")
  }

  test("a simulated participant's LLM failure fails the run as a harness failure") {
    // The failing participant is not the agent under test, so it surfaces as a harness failure.
    val llm: Llm =
      TestLlm((_, _) => CompletableFuture.failedFuture(new IllegalStateException("llm down")))
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())

    val ex = intercept[SimulationFailedException] {
      evalon.runSimple(scenario("sim-llm-fail"), agent, llm, failFastOptions)
    }
    assert(ex.getParticipant == "end_user")
    assert(ex.getCause.getMessage == "llm down")
  }

  test("an event source's LLM failure fails the run as a harness failure") {
    val eventSource = EventSourceConfig(
      name = "case_events",
      sourceType = "simulated",
      description = "a case management system",
      emits = List(EventEmitConfig("case_created", Map("id" -> "string")))
    )
    // Fail only the event source's LLM call; keep the user and agent talking (never ending) so the
    // event-source failure is the only thing that can stop the run.
    val llm: Llm = TestLlm: (system, messages) =>
      val prompt = (system +: messages.map(_.content)).mkString("\n")
      if prompt.contains("simulated event source") then
        CompletableFuture.failedFuture(new IllegalStateException("event source down"))
      else CompletableFuture.completedFuture("I need help with my order.")
    val agent: SimpleAgent =
      (_, _, _) => CompletableFuture.completedFuture(AgentReply.send("Working on it."))

    val ex = intercept[SimulationFailedException] {
      evalon.runSimple(scenario("es-llm-fail", List(eventSource)), agent, llm, failFastOptions)
    }
    assert(ex.getParticipant == "case_events")
    assert(ex.getCause.getMessage == "event source down")
  }

  // A raw Agent (implementing the trait directly, not via the SimpleAgent bridge) whose step body
  // is by-name, so it can throw synchronously or return null before yielding a Future.
  private def rawAgent(body: => Future[Action]): Agent =
    new Agent:
      def step(request: AgentStep): Future[Action] = body

  test("a raw agent whose step throws synchronously fails the run") {
    // The throw happens before a Future exists, so pipeToSelf never sees it. It must still be
    // caught and surfaced, not left to kill the actor and stall the run.
    val agent = rawAgent(throw new IllegalStateException("sync boom"))
    val ex = intercept[AgentStepFailedException] {
      evalon.run(scenario("raw-sync-throw"), agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getCause.getMessage == "sync boom")
  }

  test("a raw agent that returns a null future fails the run") {
    val agent = rawAgent(null)
    val ex = intercept[AgentStepFailedException] {
      evalon.run(scenario("raw-null"), agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getCause.isInstanceOf[NullPointerException])
  }

  test("a raw agent whose future completes with a null action fails the run") {
    // Distinct from a null future: the future is fine but yields a null action, which would
    // otherwise MatchError in recordAction. It must be surfaced as a step failure.
    val agent = rawAgent(Future.successful(null))
    val ex = intercept[AgentStepFailedException] {
      evalon.run(scenario("raw-null-action"), agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getCause.isInstanceOf[NullPointerException])
  }

  test("a participant LLM that throws synchronously fails the run as a harness failure") {
    val llm: Llm = _ => throw new IllegalStateException("sync llm boom")
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[SimulationFailedException] {
      evalon.runSimple(scenario("raw-sync-llm"), agent, llm, failFastOptions)
    }
    assert(ex.getParticipant == "end_user")
    assert(ex.getCause.getMessage == "sync llm boom")
  }

  test("a participant LLM that returns null fails the run as a harness failure") {
    val llm: Llm = _ => null
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[SimulationFailedException] {
      evalon.runSimple(scenario("raw-null-llm"), agent, llm, failFastOptions)
    }
    assert(ex.getParticipant == "end_user")
    assert(ex.getCause.isInstanceOf[NullPointerException])
  }

  test("event source name colliding with participant name is rejected at load") {
    import java.nio.file.Files
    val yaml = """
      |name: collision-test
      |description: test event source name collision
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |event_sources:
      |  agent:
      |    type: simulated
      |    description: name collision
      |eval_criteria:
      |  - name: ok
      |    description: ok
      |""".stripMargin
    val tmpPath = Files.createTempFile("collision-scenario-", ".yaml")
    try
      Files.writeString(tmpPath, yaml)
      val ex = intercept[RuntimeException] {
        EvalonRunner.loadScenario(tmpPath)
      }
      assert(ex.getMessage.contains("Failed to load scenario"))
    finally Files.deleteIfExists(tmpPath)
  }

  test("evaluated observer with no direct conversation is rejected at load") {
    import java.nio.file.Files
    val yaml = """
      |name: observer-only-test
      |description: test evaluated observer with no conversations
      |participants:
      |  end_user:
      |    type: simulated
      |  helper:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, helper]
      |    initiated_by: end_user
      |observations:
      |  - participant: agent
      |    observes: [chat]
      |eval_criteria:
      |  - name: ok
      |    description: ok
      |""".stripMargin
    val tmpPath = Files.createTempFile("observer-scenario-", ".yaml")
    try
      Files.writeString(tmpPath, yaml)
      val ex = intercept[RuntimeException] {
        EvalonRunner.loadScenario(tmpPath)
      }
      assert(ex.getMessage.contains("Failed to load scenario"))
    finally Files.deleteIfExists(tmpPath)
  }

  test("simulated observer with no direct conversation is still accepted at load") {
    import java.nio.file.Files
    val yaml = """
      |name: simulated-observer-test
      |description: simulated observers ignore observed events
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |  observer:
      |    type: simulated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |observations:
      |  - participant: observer
      |    observes: [chat]
      |eval_criteria:
      |  - name: ok
      |    description: ok
      |""".stripMargin
    val tmpPath = Files.createTempFile("sim-observer-scenario-", ".yaml")
    try
      Files.writeString(tmpPath, yaml)
      assert(EvalonRunner.loadScenario(tmpPath).observations.map(_.participant) == List("observer"))
    finally Files.deleteIfExists(tmpPath)
  }

  test("a scenario with two evaluated participants is rejected at load") {
    import java.nio.file.Files
    val yaml = """
      |name: two-evaluated-test
      |description: two agents under test
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |  supervisor:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |  - name: escalation
      |    between: [agent, supervisor]
      |eval_criteria:
      |  - name: ok
      |    description: ok
      |""".stripMargin
    val tmpPath = Files.createTempFile("two-evaluated-scenario-", ".yaml")
    try
      Files.writeString(tmpPath, yaml)
      val ex = intercept[RuntimeException] {
        EvalonRunner.loadScenario(tmpPath)
      }
      assert(ex.getMessage.contains("agent, supervisor"))
    finally Files.deleteIfExists(tmpPath)
  }

  test("a directly constructed scenario with two evaluated participants is rejected at run") {
    val base = scenario("direct-two-evaluated")
    val s = base.copy(participants =
      base.participants.updated(
        "supervisor",
        ParticipantConfig("supervisor", ParticipantType.Evaluated)
      )
    )
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("only one evaluated participant"))
  }

  test("a participant named system is rejected, so its messages can't pass for the kickoff") {
    // Where a history is shown to a model as text, the kickoff is a line from "system". An agent
    // named system would take the kickoff for its own turn, and a participant named system could
    // fake one.
    List("evaluated", "simulated").foreach { kind =>
      val other = if kind == "evaluated" then "simulated" else "evaluated"
      val loaded = loadYaml(s"""
        |name: reserved-system
        |description: d
        |participants:
        |  system:
        |    type: $kind
        |  end_user:
        |    type: $other
        |conversations:
        |  - name: chat
        |    between: [end_user, system]
        |    initiated_by: end_user
        |$criteriaYaml""")
      assert(loaded.left.exists(_.contains("'system' (the sender of the kickoff)")), (kind, loaded))
    }
  }

  test("reserved participant names are rejected in a scenario built in code too") {
    val base = scenario("reserved-direct")
    List("system", "user", "assistant").foreach { reserved =>
      val s = base.copy(
        participants = base.participants
          .removed("agent")
          .updated(
            reserved,
            ParticipantConfig(reserved, ParticipantType.Evaluated)
          ),
        conversations =
          List(ConversationConfig("chat", List("end_user", reserved), Some("end_user")))
      )
      val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
      val ex = intercept[IllegalArgumentException] {
        evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
      }
      assert(ex.getMessage.contains(s"'$reserved'"), ex.getMessage)
      assert(ex.getMessage.contains("reserved for the harness"), ex.getMessage)
    }
  }

  test("an event source declaring a reserved event name is rejected at run") {
    val source = EventSourceConfig(
      "case_events",
      "simulated",
      emits = List(EventEmitConfig(Event.AllWaiting))
    )
    val s = scenario("reserved-emit", eventSources = List(source))
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("reserved event name"))
    assert(ex.getMessage.contains("case_events: all_waiting"))
  }

  test("an event source that could never deliver an event is rejected at load") {
    // The runner delivers only declared event names, so each of these would make an LLM call per
    // message and never deliver anything.
    def withEmits(emits: String) = loadYaml(s"""
      |name: no-emits
      |description: d
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |event_sources:
      |  case_events:
      |    type: simulated
      |    description: a case system
      |$emits
      |$criteriaYaml""")
    List("", "    emits: []", "    emits:").foreach { emits =>
      val loaded = withEmits(emits)
      assert(loaded.left.exists(_.contains("case_events declares no events")), (emits, loaded))
    }
    val blank = withEmits(
      "    emits:\n      |      - event: case_update\n      |      - schema: {id: string}"
    )
    assert(blank.left.exists(_.contains("case_events: emit 2 has no event")), blank)
    // Not a list: an error of its own, which doesn't echo the value.
    val notList = withEmits("    emits: case_update_secret")
    assert(notList.left.exists(_.contains("`emits` must be a list, got string")), notList)
    assert(!notList.left.exists(_.contains("case_update_secret")), notList)
    assert(withEmits("    emits:\n      |      - event: case_update").isRight)
  }

  test("an event source with no emits is rejected in a scenario built in code too") {
    val source = EventSourceConfig("case_events", "simulated")
    val s = scenario("direct-no-emits", eventSources = List(source))
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("case_events declares no events"), ex.getMessage)
  }

  test("a directly constructed scenario with a colliding event source is rejected at run") {
    val s =
      scenario("direct-collision", eventSources = List(EventSourceConfig("agent", "simulated")))
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("collide"))
  }

  test(
    "a directly constructed scenario with an evaluated observer-only participant is rejected at run"
  ) {
    val base = scenario("direct-observer")
    val s = base.copy(
      participants = Map(
        "end_user" -> ParticipantConfig("end_user", ParticipantType.Simulated),
        "helper" -> ParticipantConfig("helper", ParticipantType.Simulated),
        "agent" -> ParticipantConfig("agent", ParticipantType.Evaluated)
      ),
      conversations = List(
        ConversationConfig("chat", List("end_user", "helper"), initiatedBy = Some("end_user"))
      ),
      observations = List(ObservationConfig("agent", List("chat")))
    )
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("agent is in no conversation"))
  }

  /** Load `yaml` from a temp file, returning the loader's error or the scenario. */
  private def loadYaml(yaml: String): Either[String, Scenario] =
    import java.nio.file.Files
    val tmpPath = Files.createTempFile("scenario-", ".yaml")
    try
      Files.writeString(tmpPath, yaml.stripMargin)
      ScenarioLoader.load(tmpPath)
    finally Files.deleteIfExists(tmpPath)

  private val criteriaYaml = """
      |eval_criteria:
      |  - name: ok
      |    description: ok
      |""".stripMargin

  test("every bundled scenario loads") {
    import java.nio.file.{Files, Path}
    import scala.jdk.CollectionConverters.*
    val paths = Files.list(Path.of("scenarios")).iterator.asScala.toList.sorted
    assert(paths.nonEmpty)
    paths.foreach(path => assert(ScenarioLoader.load(path).map(_ => ()) == Right(()), path))
  }

  test("an evaluated participant may set template with endpoint, now that remote agents get it") {
    // Rejected while a remote agent didn't receive the template (#48).
    val loaded = loadYaml("""
      |name: template-and-endpoint
      |description: a prompt for a remote agent
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |    endpoint: http://localhost:8080
      |    template: You are the hotel's agent.
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |""" + criteriaYaml)
    assert(
      loaded.map(_.participants("agent").template) == Right(Some("You are the hotel's agent."))
    )
  }

  test("a participant text field that isn't text is rejected at load, not dropped") {
    // Read leniently, a list or a number decoded as no value: a malformed template silently gave
    // the agent the generic prompt, and a malformed endpoint silently ran the built-in agent.
    def withAgentField(field: String) = """
      |name: malformed-field
      |description: a field that isn't text
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |""" + field + """
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |""" + criteriaYaml
    List(
      "template" -> """
        |    template:
        |      - You are the hotel's agent.""",
      "template" -> """
        |    template: 42""",
      "template" -> """
        |    template:
        |      prompt: You are the hotel's agent.""",
      "endpoint" -> """
        |    endpoint: [http://localhost:8080]""",
      "persona" -> """
        |    persona: [calm, precise]""",
      "goal" -> """
        |    goal: true"""
    ).foreach { (name, field) =>
      val result = loadYaml(withAgentField(field))
      assert(result.left.exists(_.contains(s"`$name`")), (field, result))
      assert(result.left.exists(_.contains("agent")), (field, result))
      val hint = if name == "endpoint" then "Write the URL as text" else s"`$name: |`"
      assert(result.left.exists(_.contains(hint)), (field, result))
    }

    // An empty value is no value, as before.
    val empty = loadYaml(withAgentField("""
      |    template:"""))
    assert(empty.isRight, empty)
  }

  test("a quoted empty or blank participant text field is no value, like an empty one") {
    // `endpoint: ""` used to count as configured: Main built a RemoteAgent for "", and with a
    // template the scenario was rejected for setting both.
    val blanks = List("\"\"", "\"   \"", "\"\\u200b\"")
    def agentYaml(fields: String) = """
      |name: blank-field
      |description: a quoted empty value
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |""" + fields + """
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |""" + criteriaYaml
    blanks.foreach { blank =>
      List("endpoint", "template", "persona", "goal").foreach { field =>
        val loaded = loadYaml(agentYaml(s"\n      |    $field: $blank"))
        val agent = loaded.fold(e => fail(s"$field: $blank: $e"), _.participants("agent"))
        assert(agent.endpoint.isEmpty && agent.template.isEmpty, (field, blank, agent))
        assert(agent.persona.isEmpty && agent.goal.isEmpty, (field, blank, agent))
      }
      val withTemplate = loadYaml(agentYaml(s"""
        |    endpoint: $blank
        |    template: You are the hotel's agent."""))
      assert(withTemplate.isRight, (blank, withTemplate))
    }
  }

  test("a rejected participant field's value stays out of the error") {
    // The error reaches stderr and CI logs, and a misplaced endpoint object can hold a credential.
    val result = loadYaml("""
      |name: endpoint-object
      |description: an endpoint written as an object
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |    endpoint:
      |      url: http://localhost:8080
      |      headers:
      |        Authorization: Bearer sk-test-secret
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |""" + criteriaYaml)
    val error = result.left.getOrElse(fail(s"expected a load error, got $result"))
    assert(error.contains("agent") && error.contains("`endpoint`") && error.contains("object"))
    // A URL isn't prose: the block-scalar hint for templates would be wrong advice here.
    assert(error.contains("Write the URL as text"), error)
    assert(!error.contains("block scalar"), error)
    List("sk-test-secret", "Authorization", "localhost").foreach { part =>
      assert(!error.contains(part), error)
    }
  }

  test("malformed scenario fields are rejected at load instead of using defaults") {
    // Each case matched #50: present but wrong type or not an allowed enum value.
    def baseYaml(
        agentType: String = "evaluated",
        agentFields: String = "",
        topLevel: String = "",
        between: String = "[end_user, agent]",
        initiatedBy: String = "end_user"
    ) = s"""
      |name: malformed-scenario
      |description: d
      |$topLevel
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: $agentType
      |$agentFields
      |conversations:
      |  - name: chat
      |    between: $between
      |    initiated_by: $initiatedBy
      |$criteriaYaml"""

    def criterionYaml(extra: String) = s"""
      |name: malformed-criterion
      |description: d
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |eval_criteria:
      |  - name: c1
      |    description: checks something
      |$extra"""

    List(
      (
        "type",
        loadYaml(baseYaml(agentType = "evalauted")),
        List("agent", "`type`", "evaluated", "simulated", "custom")
      ),
      (
        "response_speed typo",
        loadYaml(baseYaml(agentFields = "    response_speed: fsat")),
        List("agent", "`response_speed`", "fast", "medium", "slow")
      ),
      (
        "response_speed list",
        loadYaml(baseYaml(agentFields = "    response_speed: [fast]")),
        List("agent", "`response_speed`")
      ),
      (
        "max_turns string",
        loadYaml(baseYaml(topLevel = "max_turns: ten")),
        List("`max_turns`")
      ),
      (
        "max_turns float",
        loadYaml(baseYaml(topLevel = "max_turns: 2.5")),
        List("`max_turns`")
      ),
      (
        "eval_prompt_template list",
        loadYaml(baseYaml(topLevel = "eval_prompt_template: [x]")),
        List("`eval_prompt_template`")
      ),
      (
        "initiated_by list",
        loadYaml(baseYaml(initiatedBy = "[end_user]")),
        List("chat", "`initiated_by`")
      ),
      (
        "between string",
        loadYaml(baseYaml(between = "end_user")),
        List("chat", "`between`", "list")
      ),
      (
        "weight",
        loadYaml(criterionYaml("    weight: heavy")),
        List("criterion 1", "`weight`")
      ),
      (
        "pass_threshold",
        loadYaml(criterionYaml("    pass_threshold: high")),
        List("criterion 1", "`pass_threshold`")
      ),
      (
        "require_tool_call",
        loadYaml(criterionYaml("    require_tool_call: yes-please")),
        List("criterion 1", "`require_tool_call`", "boolean")
      )
    ).foreach { (label, result, parts) =>
      assert(result.isLeft, s"$label should fail at load, got $result")
      val error = result.swap.toOption.get
      parts.foreach(part => assert(error.contains(part), s"$label: expected '$part' in: $error"))
    }

    // Absent fields still use defaults (not an error).
    assert(loadYaml(baseYaml()).isRight)
    val withDefaults = loadYaml(baseYaml(topLevel = "max_turns: 10"))
    assert(withDefaults.map(_.maxTurns) == Right(10))
  }

  test("a scenario with no evaluated participant is rejected at load") {
    val result = loadYaml("""
      |name: no-evaluated
      |description: nothing under test
      |participants:
      |  end_user:
      |    type: simulated
      |  helper:
      |    type: simulated
      |conversations:
      |  - name: chat
      |    between: [end_user, helper]
      |    initiated_by: end_user
      |""" + criteriaYaml)
    assert(result.left.exists(_.contains("no evaluated participant")), result)
  }

  test("a scenario with only a name and description is rejected at load") {
    val result = loadYaml("""
      |name: empty
      |description: nothing at all
      |""")
    assert(result.isLeft, result)
  }

  test("an evaluated participant in no conversation is rejected at load") {
    val result = loadYaml("""
      |name: no-conversation
      |description: the agent is never in a conversation
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |""" + criteriaYaml)
    assert(result.left.exists(_.contains("agent is in no conversation")), result)
  }

  test("an evaluated participant in two conversations is rejected at load") {
    val result = loadYaml("""
      |name: two-conversations
      |description: the agent can't choose where to post
      |participants:
      |  end_user:
      |    type: simulated
      |  supervisor:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |  - name: escalation
      |    between: [agent, supervisor]
      |""" + criteriaYaml)
    assert(result.left.exists(_.contains("chat, escalation")), result)
    assert(result.left.exists(_.contains("issues/33")), result)
  }

  test("an observed conversation does not count as the evaluated participant's second") {
    val result = loadYaml("""
      |name: assist
      |description: the agent assists a representative and observes the customer chat
      |participants:
      |  end_user:
      |    type: simulated
      |  representative:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: support_chat
      |    between: [end_user, representative]
      |    initiated_by: end_user
      |  - name: agent_assist
      |    between: [agent, representative]
      |observations:
      |  - participant: agent
      |    observes: [support_chat]
      |""" + criteriaYaml)
    assert(result.isRight, result)
  }

  test("an initiator outside its conversation is rejected at load") {
    // The runner sends the kickoff to the initiator, which would then open a conversation it
    // isn't in. Here the evaluated agent would post into the customer's chat.
    val result = loadYaml("""
      |name: outside-initiator
      |description: the agent kicks off a conversation it is not in
      |participants:
      |  end_user:
      |    type: simulated
      |  representative:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: support_chat
      |    between: [end_user, representative]
      |    initiated_by: agent
      |  - name: agent_assist
      |    between: [agent, representative]
      |""" + criteriaYaml)
    assert(result.left.exists(_.contains("support_chat is initiated by agent")), result)
  }

  test("an initiator that is not a participant is rejected at load") {
    // A misspelt initiator gets no kickoff, so the conversation never starts.
    val result = loadYaml("""
      |name: unknown-initiator
      |description: the initiator is misspelt
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: enduser
      |""" + criteriaYaml)
    assert(result.left.exists(_.contains("chat is initiated by enduser")), result)
  }

  test("a conversation member that is not a participant is rejected at load") {
    // The same typo in between and initiated_by passes the initiator check, but nobody is spawned
    // as costumer: the kickoff goes nowhere and the run is judged on an empty transcript.
    val result = loadYaml("""
      |name: misspelt-member
      |description: the customer is misspelt in the conversation
      |participants:
      |  customer:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [costumer, agent]
      |    initiated_by: costumer
      |""" + criteriaYaml)
    assert(result.left.exists(_.contains("chat: costumer")), result)
  }

  /** An assist scenario whose observations block is `observations`. */
  private def assistYaml(observations: String): String = """
      |name: assist-observations
      |description: the agent assists a representative and observes the customer chat
      |participants:
      |  end_user:
      |    type: simulated
      |  representative:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: support_chat
      |    between: [end_user, representative]
      |    initiated_by: end_user
      |  - name: agent_assist
      |    between: [agent, representative]
      |event_sources:
      |  case_events:
      |    type: simulated
      |    description: a case system
      |    emits:
      |      - event: case_update
      |observations:""" + "\n" + observations + criteriaYaml

  test("two conversations with the same name are rejected at load") {
    val result = loadYaml("""
      |name: duplicate-conversation
      |description: two conversations share a name
      |participants:
      |  end_user:
      |    type: simulated
      |  supervisor:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |  - name: chat
      |    between: [supervisor, end_user]
      |""" + criteriaYaml)
    assert(result.left.exists(_.contains("chat")), result)
    assert(result.left.exists(_.contains("more than once")), result)
  }

  test("a conversation named like an event source is rejected at load") {
    val result = loadYaml("""
      |name: shared-name
      |description: a conversation and an event source share a name
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |event_sources:
      |  chat:
      |    type: simulated
      |    description: a case system
      |""" + criteriaYaml)
    assert(result.left.exists(_.contains("both a conversation and an event source: chat")), result)
  }

  test("a conversation with no name is rejected at load") {
    // A missing name decodes as "", so two unnamed conversations would also share a name. A name
    // that shows nothing is no name either: whitespace, Unicode spaces that String.trim keeps,
    // invisible format characters, and control characters, as YAML escapes.
    val names = List(
      "",
      """ name: "   """",
      """ name: "\u00A0"""",
      """ name: "\u3000\u2003"""",
      """ name: "\u200B\uFEFF"""",
      """ name: "\u0000\u0085""""
    )
    names.foreach { name =>
      val result = loadYaml(s"""
        |name: unnamed-conversation
        |description: the conversation has no name
        |participants:
        |  end_user:
        |    type: simulated
        |  agent:
        |    type: evaluated
        |conversations:
        |  -$name
        |    between: [end_user, agent]
        |    initiated_by: end_user
        |""" + criteriaYaml)
      assert(result.left.exists(_.contains("no name")), (name, result))
    }
  }

  test("a misspelt observation is rejected at load") {
    // Each observation would silently do nothing: the agent never sees the customer chat, and the
    // run is still judged.
    val cases = List(
      // Observer not a participant.
      "|  - participant: agnet\n|    observes: [support_chat]\n" -> "agnet",
      // Observed target neither a conversation nor an event source.
      "|  - participant: agent\n|    observes: [suport_chat]\n" -> "suport_chat",
      // Nothing observed, e.g. a misspelt `observes` key.
      "|  - participant: agent\n|    observe: [support_chat]\n" -> "observes nothing"
    )
    cases.foreach { (observations, expected) =>
      val result = loadYaml(assistYaml(observations))
      assert(result.left.exists(_.contains(expected)), (observations, result))
    }
  }

  test("an observation of a conversation and an event source loads") {
    val result =
      loadYaml(assistYaml("|  - participant: agent\n|    observes: [support_chat, case_events]\n"))
    assert(
      result.map(_.observations.flatMap(_.observes)) == Right(List("support_chat", "case_events"))
    )
  }

  test("a runner for a misspelt observation is rejected when built") {
    val base = scenario("direct-misspelt-observation")
    val s = base.copy(observations = List(ObservationConfig("agent", List("chta"))))
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("chta"))
  }

  test("a scenario with no eval criteria is rejected at load") {
    val result = loadYaml("""
      |name: no-criteria
      |description: nothing to judge
      |participants:
      |  end_user:
      |    type: simulated
      |  agent:
      |    type: evaluated
      |conversations:
      |  - name: chat
      |    between: [end_user, agent]
      |    initiated_by: end_user
      |""")
    assert(result.left.exists(_.contains("no eval_criteria")), result)
  }

  test("a criterion with no description is rejected at load") {
    // Each would load as a criterion the judge is asked to apply with nothing to judge against.
    val criteria = List(
      "[{}]",
      """[""]""",
      """[{name: ok, description: "  "}]""",
      """[{name: ok, description: ok}, {name: tone}]""",
      // Unicode whitespace that String.trim keeps (no-break, ideographic, em space), invisible
      // format characters (zero-width space, byte order mark), and ISO control characters (NUL,
      // next line, delete), as YAML escapes.
      """[{name: ok, description: "\u00A0"}]""",
      """[{name: ok, description: "\u3000"}]""",
      """[{name: ok, description: "\u2003\u00A0"}]""",
      """[{name: ok, description: "\u200B\uFEFF"}]""",
      """[{name: ok, description: "\u0000"}]""",
      """[{name: ok, description: "\u0085"}]""",
      """[{name: ok, description: "\u007F\u0000 \u0085"}]"""
    )
    criteria.foreach { yaml =>
      val result = loadYaml(s"""
        |name: blank-criterion
        |description: a criterion with nothing to judge
        |participants:
        |  end_user:
        |    type: simulated
        |  agent:
        |    type: evaluated
        |conversations:
        |  - name: chat
        |    between: [end_user, agent]
        |    initiated_by: end_user
        |eval_criteria: $yaml
        |""")
      assert(result.left.exists(_.contains("no description")), (yaml, result))
    }
  }

  test("a directly constructed criterion with a null description is rejected at run") {
    val base = scenario("direct-null-criterion")
    val s = base.copy(evalCriteria =
      base.evalCriteria :+ EvalCriterion("tone", null, CriterionType.Binary, false)
    )
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("criterion 2 (tone) has no description"))
  }

  test("a directly constructed scenario with no eval criteria is rejected at run") {
    val s = scenario("direct-no-criteria").copy(evalCriteria = Nil)
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("no eval_criteria"))
  }

  test("a directly constructed scenario with no evaluated participant is rejected at run") {
    val base = scenario("direct-no-evaluated")
    val s = base.copy(participants =
      base.participants.updated("agent", ParticipantConfig("agent", ParticipantType.Simulated))
    )
    val agent: SimpleAgent = (_, _, _) => CompletableFuture.completedFuture(AgentReply.end())
    val ex = intercept[IllegalArgumentException] {
      evalon.runSimple(s, agent, judgeAndChatLlm, failFastOptions)
    }
    assert(ex.getMessage.contains("no evaluated participant"))
  }

  private def scenario(
      name: String,
      eventSources: List[EventSourceConfig] = Nil
  ): Scenario =
    Scenario(
      name = name,
      description = "shared-system test",
      participants = Map(
        "end_user" -> ParticipantConfig("end_user", ParticipantType.Simulated),
        "agent" -> ParticipantConfig("agent", ParticipantType.Evaluated)
      ),
      conversations = List(
        ConversationConfig("chat", List("end_user", "agent"), initiatedBy = Some("end_user"))
      ),
      eventSources = eventSources,
      evalCriteria = List(
        EvalCriterion(
          name = "ok",
          description = "ok",
          criterionType = CriterionType.Binary,
          requireToolCall = false
        )
      )
    )
