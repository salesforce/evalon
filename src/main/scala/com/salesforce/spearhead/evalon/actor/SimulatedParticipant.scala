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

import scala.concurrent.duration.*
import scala.util.{Failure, Random, Success, Try}

import io.circe.Json
import io.circe.syntax.*
import org.apache.pekko.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import org.apache.pekko.actor.typed.{ActorRef, Behavior}

import com.salesforce.spearhead.evalon.llm.{ChatMessage, Llm, LlmRequest, LlmResponse, LlmTool}
import com.salesforce.spearhead.evalon.model.{
  Action,
  ConversationConfig,
  Message,
  ParticipantConfig,
  ResponseSpeed,
  Text
}

/**
 * An LLM-driven participant that plays a role in the simulation.
 *
 * It keeps one timeline of everything said in its conversations, and of what it observes: messages
 * in conversations it observes but isn't in, and events from event sources it observes. Whenever
 * something from someone else is newer than the last prompt it built, it takes a turn: the model
 * sees the whole timeline, with new lines marked, and acts only through tool calls. It may send
 * several messages, to any of its conversations, in one turn, or call nothing and stay silent.
 *
 * Three states: idle → thinking → generating. Thinking simulates absorbing incoming messages: a new
 * delivery resets the `response_speed` delay. Deliveries during generation are added to the
 * timeline; if any is from someone else, another turn follows, after the full delay again.
 */
object SimulatedParticipant:

  private case class Setup(
      config: ParticipantConfig,
      llm: Llm,
      runner: ActorRef[ScenarioRunner.Command],
      conversations: List[ConversationConfig],
      observed: List[ConversationConfig],
      observesEvents: Boolean,
      observersOf: Map[String, List[String]],
      idleReporter: IdleReporter
  ):
    def observesAnything: Boolean = observed.nonEmpty || observesEvents

    /**
     * Who reads a conversation the participant is alone in: its observers. Only these are named in
     * the prompt. Observers of a conversation with other members stay unnamed, so those members (a
     * customer, say) aren't told someone is watching.
     */
    def readersOfSolo(conv: ConversationConfig): Option[List[String]] =
      Option.when(conv.between.forall(_ == config.name))(
        observersOf.getOrElse(conv.name, Nil).filter(_ != config.name)
      )

    /** Whether the participant posts in a conversation only its observers read. */
    def postsToObservers: Boolean = conversations.exists(c => readersOfSolo(c).exists(_.nonEmpty))

    /**
     * Whether `end_conversation` is offered. It ends the whole run, so only a participant that is
     * in a conversation with someone else may call it: one whose conversations have no other
     * members (a supervisor posting to whoever observes it) would end conversations it isn't part
     * of.
     */
    val canEnd: Boolean = conversations.exists(_.between.exists(_ != config.name))

  /**
   * What a timeline line is: a message in one of the participant's conversations, the runner
   * opening one of them (not anyone's message), a message in a conversation it only observes, or an
   * observed event.
   */
  private enum Kind:
    case Said, Kickoff, Observed, Event

  /**
   * One line of the timeline. The participant's own lines have its name as `sender` and are seen
   * from the start; others' lines are seen once a prompt has shown them. An event line has the
   * event's name as `sender`, its data as `content`, and no conversation.
   */
  private case class Line(
      conversation: String,
      sender: String,
      content: String,
      seen: Boolean,
      kind: Kind = Kind.Said
  ):
    def kickoff: Boolean = kind == Kind.Kickoff

  private case class History(lines: Vector[Line]):
    def add(line: Line): History = copy(lines = lines :+ line)
    def markSeen(shown: Line => Boolean): History =
      copy(lines = lines.map(l => if shown(l) then l.copy(seen = true) else l))
    def hasUnseen: Boolean = lines.exists(!_.seen)

    /** The earliest conversation whose kickoff the participant hasn't had a turn for yet. */
    def nextKickoff: Option[String] =
      lines.collectFirst { case l if !l.seen && l.kickoff => l.conversation }

  /** What one turn asked for, after validating the model's tool calls. */
  private[actor] enum TurnAction:
    case Send(conversation: String, text: String)
    case End

  // Internal command: an LLM call finished. Carries what's needed to validate and retry it.
  private[actor] case class TurnResult(
      request: LlmRequest,
      allowed: List[String],
      attempt: Int,
      result: Try[LlmResponse]
  )

  // Internal command (timer fires after thinking delay)
  private[actor] case object ThinkingComplete

  type Cmd = Participant.Command | TurnResult | ThinkingComplete.type

  private val ThinkingTimerKey = "thinking"

  private[actor] val SendMessage = "send_message"
  private[actor] val EndConversation = "end_conversation"

  /** Retries of a turn whose tool calls were invalid, before the run fails. */
  private val MaxRetries = 1

  /**
   * `conversations` is the scenario's conversations by name; the participant keeps those it is in.
   * It is required: a participant with none has nowhere to post and would stay silent forever.
   * `observes` is what the participant observes: conversations it isn't in, and event sources. The
   * runner delivers their traffic; this tells the model what it is reading. `observersOf` maps a
   * conversation to those who observe it without being in it; the prompt names them for a
   * conversation the participant is alone in, since they are who reads what it writes there.
   */
  def apply(
      config: ParticipantConfig,
      llm: Llm,
      runner: ActorRef[ScenarioRunner.Command],
      conversations: Map[String, ConversationConfig],
      observes: Set[String] = Set.empty,
      observersOf: Map[String, List[String]] = Map.empty
  ): Behavior[Cmd] =
    Behaviors.setup { _ =>
      val (mine, others) =
        conversations.values.toList.sortBy(_.name).partition(_.between.contains(config.name))
      val setup = Setup(
        config,
        llm,
        runner,
        mine,
        observed = others.filter(c => observes(c.name)),
        observesEvents = observes.exists(target => !conversations.contains(target)),
        observersOf,
        IdleReporter(config.name, runner)
      )
      setup.idleReporter.reportIdle() // waits for a message before it speaks
      Behaviors.withTimers(timers => idle(setup, History(Vector.empty), timers))
    }

  private def thinkingDelay(setup: Setup): FiniteDuration =
    setup.config.responseSpeed match
      case Some(ResponseSpeed.Fast) => (2000 + Random.nextInt(1000)).millis
      case Some(ResponseSpeed.Medium) => (5000 + Random.nextInt(1000)).millis
      case Some(ResponseSpeed.Slow) => (8000 + Random.nextInt(2000)).millis
      case None => 0.millis

  /** Add a delivery to the timeline (see [[Kind]]). */
  private def received(setup: Setup, history: History, delivery: Participant.Command) =
    setup.idleReporter.received()
    delivery match
      case Participant.ReceiveMessage(msg, conversation) =>
        val own = msg.sender == setup.config.name
        history.add(Line(conversation, msg.sender, msg.content, seen = own))
      case Participant.Kickoff(conversation) =>
        val kickoff = Participant.KickoffMessage
        history.add(Line(conversation, kickoff.sender, kickoff.content, seen = false, Kind.Kickoff))
      case Participant.ReceiveObserved(msg, conversation) =>
        history.add(Line(conversation, msg.sender, msg.content, seen = false, Kind.Observed))
      case Participant.ReceiveEvents(events) =>
        events.foldLeft(history) { (h, event) =>
          h.add(Line("", event.name, event.data.asJson.noSpaces, seen = false, Kind.Event))
        }

  /** Return to idle, telling the runner (for idle detection). */
  private def goIdle(setup: Setup, history: History, timers: TimerScheduler[Cmd]): Behavior[Cmd] =
    setup.idleReporter.reportIdle()
    idle(setup, history, timers)

  /** Idle state — waiting for deliveries. Every one prompts a turn, observations included. */
  private def idle(
      setup: Setup,
      history: History,
      timers: TimerScheduler[Cmd]
  ): Behavior[Cmd] = Behaviors.receive {
    case (ctx, delivery: Participant.Command) =>
      enterThinking(setup, received(setup, history, delivery), timers, ctx)

    case (ctx, result: TurnResult) =>
      ctx.log.error("Unexpected TurnResult in idle state: {}", result)
      Behaviors.same

    case (_, ThinkingComplete) =>
      Behaviors.same
  }

  /** Enter thinking: schedule the delay (or skip straight to the turn if no delay configured). */
  private def enterThinking(
      setup: Setup,
      history: History,
      timers: TimerScheduler[Cmd],
      ctx: ActorContext[Cmd]
  ): Behavior[Cmd] =
    val delay = thinkingDelay(setup)
    if delay > 0.millis then
      ctx.log.info("{} entering thinking ({}ms)", setup.config.name, delay.toMillis)
      timers.startSingleTimer(ThinkingTimerKey, ThinkingComplete, delay)
      thinking(setup, history, timers)
    else startTurn(setup, history, timers, ctx)

  /** Thinking state — absorbing messages, timer running. Resets on any new input. */
  private def thinking(
      setup: Setup,
      history: History,
      timers: TimerScheduler[Cmd]
  ): Behavior[Cmd] = Behaviors.receive {
    case (ctx, delivery: Participant.Command) =>
      val delay = thinkingDelay(setup)
      ctx.log.info("{} resetting thinking timer ({}ms)", setup.config.name, delay.toMillis)
      timers.startSingleTimer(ThinkingTimerKey, ThinkingComplete, delay)
      thinking(setup, received(setup, history, delivery), timers)

    case (ctx, ThinkingComplete) =>
      ctx.log.info("{} thinking complete, starting turn", setup.config.name)
      startTurn(setup, history, timers, ctx)

    case (ctx, result: TurnResult) =>
      ctx.log.error("Unexpected TurnResult in thinking state: {}", result)
      Behaviors.same
  }

  /** Conversations that have started: no initiator, or the initiator has spoken there. */
  private def startedConversations(setup: Setup, history: History): Set[String] =
    setup.conversations.collect {
      case conv
          if conv.initiatedBy.forall(initiator =>
            history.lines.exists(line =>
              line.conversation == conv.name && line.sender == initiator && !line.kickoff
            )
          ) =>
        conv.name
    }.toSet

  /**
   * Conversations the participant may post in on an ordinary turn: those that have started, and
   * those it initiates.
   */
  private def allowedConversations(setup: Setup, started: Set[String]): List[String] =
    setup.conversations.collect {
      case conv if started(conv.name) || conv.initiatedBy.contains(setup.config.name) => conv.name
    }

  private def startTurn(
      setup: Setup,
      history: History,
      timers: TimerScheduler[Cmd],
      ctx: ActorContext[Cmd]
  ): Behavior[Cmd] =
    // A kickoff turn opens one conversation, offered alone: offered anything else, the opening
    // line could go to the wrong one. It shows and marks seen only that conversation, so anything
    // that arrived meanwhile, including another kickoff or an observation, is still new and gets
    // the next turn. Any other turn shows everything.
    val opening = history.nextKickoff
    val shown: Line => Boolean = opening match
      case Some(conversation) =>
        line => line.kind != Kind.Event && line.conversation == conversation
      case None => _ => true
    val started = startedConversations(setup, history)
    val allowed = opening.fold(allowedConversations(setup, started))(List(_))
    if allowed.isEmpty then
      ctx.log.info("{} has no conversation it may post in yet", setup.config.name)
      goIdle(setup, history.markSeen(shown), timers)
    else
      val timeline = renderTimeline(setup.config.name, history, shown, opening)
      val request = LlmRequest(
        system = buildSystemPrompt(setup, started),
        messages = List(ChatMessage.user(timeline)),
        tools = turnTools(allowed, setup.canEnd)
      )
      call(setup, request, allowed, attempt = 0, ctx)
      generating(setup, history.markSeen(shown), timers)

  private def call(
      setup: Setup,
      request: LlmRequest,
      allowed: List[String],
      attempt: Int,
      ctx: ActorContext[Cmd]
  ): Unit =
    ctx.pipeToSelf(setup.llm.completeAsync(request))(TurnResult(request, allowed, attempt, _))

  /** Generating state — LLM call in flight. Incoming messages join the timeline. */
  private def generating(
      setup: Setup,
      history: History,
      timers: TimerScheduler[Cmd]
  ): Behavior[Cmd] = Behaviors.receive {
    case (_, delivery: Participant.Command) =>
      generating(setup, received(setup, history, delivery), timers)

    case (_, ThinkingComplete) =>
      Behaviors.same

    case (ctx, TurnResult(_, _, _, Failure(cause))) =>
      // A failed simulator LLM call is a broken harness, not a real "say nothing". Fail the
      // run fast instead of leaving this participant silently mute.
      ctx.log.error("LLM call failed for participant {}", setup.config.name, cause)
      fail(setup, cause)

    case (ctx, TurnResult(request, allowed, attempt, Success(response))) =>
      parseTurn(response, allowed, setup.canEnd) match
        case Left(problem) if attempt < MaxRetries =>
          ctx.log.warn("{} made invalid tool calls, retrying: {}", setup.config.name, problem)
          call(setup, withRetryNote(request, problem), allowed, attempt + 1, ctx)
          Behaviors.same
        case Left(problem) =>
          fail(setup, IllegalStateException(s"Invalid tool calls after a retry: $problem"))
        case Right(actions) =>
          val text = Option(response.text).map(_.trim).getOrElse("")
          if text.nonEmpty then
            ctx.log.debug("{} wrote text outside tool calls: {}", setup.config.name, text)
          if actions.isEmpty then ctx.log.info("{} stayed silent (no tool call)", setup.config.name)
          val repeated = Option(response.toolCalls).fold(0)(_.size) - actions.size
          if repeated > 0 && !actions.contains(TurnAction.End) then
            ctx.log.warn("{} repeated a call in one turn; sent once", setup.config.name)
          act(setup, history, actions, allowed, timers, ctx)
  }

  private def fail(setup: Setup, cause: Throwable): Behavior[Cmd] =
    setup.runner ! ScenarioRunner.ParticipantFailed(setup.config.name, cause)
    Behaviors.stopped

  /**
   * Send the turn's messages in order, then end the run if the turn ends with `end_conversation`
   * ([[parseTurn]] drops anything after it). Otherwise take another turn if something unseen
   * arrived meanwhile. `allowed` is where the turn could post, never empty (see [[startTurn]]).
   */
  private def act(
      setup: Setup,
      history: History,
      actions: List[TurnAction],
      allowed: List[String],
      timers: TimerScheduler[Cmd],
      ctx: ActorContext[Cmd]
  ): Behavior[Cmd] =
    val name = setup.config.name
    actions match
      case TurnAction.Send(conversation, text) :: rest =>
        setup.runner ! ScenarioRunner.ParticipantResponse(
          name,
          conversation,
          Action.Send(Message(name, text))
        )
        act(
          setup,
          history.add(Line(conversation, name, text, seen = true)),
          rest,
          allowed,
          timers,
          ctx
        )

      case TurnAction.End :: _ =>
        // The runner records [END] in a conversation: of those this turn could post in, the one
        // with the latest message, or the first if none has one. Never one the participant only observes,
        // or one that is waiting for another participant to open it, as when the turn was
        // prompted by an observation before anything was said to it.
        val conversation = history.lines.reverseIterator
          .collectFirst {
            case line if line.kind == Kind.Said && allowed.contains(line.conversation) =>
              line.conversation
          }
          .getOrElse(allowed.head)
        setup.runner ! ScenarioRunner.ParticipantResponse(name, conversation, Action.End)
        goIdle(setup, history, timers)

      case Nil =>
        if history.hasUnseen then enterThinking(setup, history, timers, ctx)
        else goIdle(setup, history, timers)

  /** The turn's actions, or why its tool calls are invalid. */
  private[actor] def parseTurn(
      response: LlmResponse,
      allowed: List[String],
      canEnd: Boolean
  ): Either[String, List[TurnAction]] =
    // Calls after end_conversation never run (the run ends), so they aren't validated: an invalid
    // one must not cancel a valid ending. An end_conversation that wasn't offered ends nothing.
    val all = Option(response.toolCalls).getOrElse(Nil)
    val endAt = if canEnd then all.indexWhere(_.name == EndConversation) else -1
    val calls = if endAt >= 0 then all.take(endAt + 1) else all
    val parsed = calls.map { call =>
      val arguments = Option(call.arguments).getOrElse(Json.Null)
      val args = arguments.hcursor
      call.name match
        // Every tool's schema is an object, so anything else is malformed, even for a tool that
        // takes no arguments: a broken end_conversation must not end the run.
        case name if !arguments.isObject =>
          Left(s"$name needs a JSON object as arguments, got ${arguments.noSpaces}")
        case SendMessage =>
          (args.get[String]("conversation").toOption, args.get[String]("text").toOption) match
            case (Some(conv), _) if !allowed.contains(conv) =>
              Left(
                s"""$SendMessage to "$conv", which is not one of ${allowed.mkString(", ")}"""
              )
            case (Some(conv), Some(text)) if text.trim.nonEmpty =>
              Right(TurnAction.Send(conv, text.trim))
            case _ =>
              Left(s"$SendMessage needs a conversation and non-empty text, got ${call.arguments}")
        case EndConversation if canEnd => Right(TurnAction.End)
        case EndConversation =>
          Left(
            s"$EndConversation isn't available to you: none of your conversations has another " +
              "member, so ending isn't yours to decide"
          )
        case other => Left(s"unknown tool $other")
    }
    val problems = parsed.collect { case Left(problem) => problem }
    if problems.nonEmpty then Left(problems.mkString("; "))
    // A model can emit the same call twice in one turn. The same text twice in one conversation is
    // never meant, and posting it would show up as a duplicate message, so it is sent once.
    else Right(parsed.collect { case Right(action) => action }.distinct)

  private def withRetryNote(request: LlmRequest, problem: String): LlmRequest =
    val note =
      s"\n\n[system]: Your last reply was rejected and nothing was sent: $problem. Try again."
    request.copy(messages =
      request.messages.init :+ ChatMessage.user(request.messages.last.content + note)
    )

  private def turnTools(allowed: List[String], canEnd: Boolean): List[LlmTool] =
    val send =
      LlmTool(
        SendMessage,
        "Send a message in one of your conversations. Only that conversation's participants " +
          "see it. Call it once per message; you may send to several conversations in one turn.",
        Json.obj(
          "type" -> "object".asJson,
          "properties" -> Json.obj(
            "conversation" -> Json.obj(
              "type" -> "string".asJson,
              "enum" -> allowed.asJson,
              "description" -> "The conversation to post in.".asJson
            ),
            "text" -> Json.obj(
              "type" -> "string".asJson,
              "description" -> "The message, exactly as its readers should see it.".asJson
            )
          ),
          "required" -> List("conversation", "text").asJson
        )
      )
    val end = LlmTool(
      EndConversation,
      "End the whole simulation. Only when your goal is achieved or the others have clearly " +
        "wrapped up.",
      Json.obj("type" -> "object".asJson, "properties" -> Json.obj())
    )
    if canEnd then List(send, end) else List(send)

  /**
   * The `shown` lines as one transcript, tagged with sender and conversation, or with the event's
   * name. On a kickoff turn the nudge asks to open the `opening` conversation.
   */
  private def renderTimeline(
      name: String,
      history: History,
      shown: Line => Boolean,
      opening: Option[String]
  ): String =
    val lines = history.lines.collect {
      case line if shown(line) =>
        val marker = if line.seen then "" else "(new) "
        val tag = line.kind match
          case Kind.Event => s"event ${line.sender}"
          case Kind.Observed => s"${line.sender} in ${line.conversation}, observed"
          case Kind.Said | Kind.Kickoff =>
            val who = if line.sender == name then "you" else line.sender
            s"$who in ${line.conversation}"
        s"$marker[$tag]: ${line.content}"
    }
    val nudge = opening match
      case Some(conv) =>
        s"""[system]: Open "$conv" now: call $SendMessage there with your opening message."""
      case None =>
        s"[system]: It's your turn. Call $SendMessage for each message you want to send, " +
          "or call no tool to stay silent."
    (lines :+ "" :+ nudge).mkString("\n")

  private def buildSystemPrompt(setup: Setup, started: Set[String]): String =
    val config = setup.config
    // Status comes from the conversations themselves, not from what this turn offers: an opening
    // turn offers one conversation, but the others are no less started.
    val conversationList = setup.conversations.map { conv =>
      val others = conv.between.filter(_ != config.name)
      val members = setup.readersOfSolo(conv) match
        case Some(Nil) => " (no other members, and no one observes it)"
        case Some(readers) => s" (no other members) observed by: ${readers.mkString(", ")}"
        case None => s" with: ${others.mkString(", ")}"
      val notStarted = conv.initiatedBy match
        case Some(_) if started(conv.name) => ""
        case Some(initiator) if initiator == config.name => " (not started yet: you open it)"
        case Some(initiator) => s" (not started yet: you can post here once $initiator has)"
        case None => ""
      s"""- "${conv.name}"$members$notStarted"""
    }

    // Said only to a participant that observes something, so other prompts are unchanged.
    val observedList =
      if setup.observed.isEmpty then ""
      else
        val list =
          setup.observed.map(c => s"""- "${c.name}" between: ${c.between.mkString(", ")}""")
        s"""

You also observe these conversations. You see their messages, but you can't post there:
${list.mkString("\n")}"""
    val observedTags = List(
      Option.when(setup.observed.nonEmpty)(
        "lines from conversations you observe are tagged [sender in conversation, observed]"
      ),
      Option.when(setup.observesEvents)(
        "events you observe are tagged [event name], followed by the event's data"
      )
    ).flatten
    val tagsNote = if observedTags.isEmpty then "" else observedTags.mkString(" ", "; ", ".")
    // Said only to a participant that posts to observers, as listed above: other prompts are
    // unchanged.
    val reaches =
      if setup.postsToObservers then
        "A message reaches the participants of that conversation and anyone listed as observing it, so write for them, not for participants of your other conversations."
      else
        "A message reaches only the participants of that conversation, so address them, not participants of your other conversations."
    val wakes =
      if setup.observesAnything then
        "when someone writes to you, or when something new appears in what you observe"
      else "when someone writes to you"

    val ending =
      if setup.canEnd then
        s"""

Call $EndConversation ONLY when the conversation is genuinely complete: your goal has been achieved or the other party has clearly wrapped up. Never end while you are mid-task, waiting for information, or correcting yourself. When in doubt, do not end."""
      else ""

    // How the harness works: included with or without a template, like the [END] rule used to be.
    val harness =
      s"""You are in these conversations:
${conversationList.mkString("\n")}$observedList

You see all of them in one timeline, in order. Each line is tagged [sender in conversation]; your own lines are tagged [you in conversation], and lines marked (new) arrived since your last turn.$tagsNote

To send a message, call $SendMessage with the conversation and the text. $reaches You may call $SendMessage several times in one turn, for example to answer in one conversation and ask something in another. If nothing needs saying, call no tool: you stay silent, and get another turn $wakes. Text outside tool calls is never delivered.$ending"""

    Text.present(config.template) match
      case Some(template) => s"$template\n\n$harness"
      case None =>
        s"""You are role-playing as a simulated participant.

Your name/role: ${config.name}
Your persona: ${config.persona}
Your goal: ${config.goal}

Stay in character. Respond naturally based on the conversation so far.

$harness"""
