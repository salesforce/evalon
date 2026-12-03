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

import scala.concurrent.Future
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

import org.apache.pekko.actor.typed.scaladsl.{ActorContext, Behaviors}
import org.apache.pekko.actor.typed.{ActorRef, Behavior}

import com.salesforce.spearhead.evalon.agent.{Agent, AgentStep}
import com.salesforce.spearhead.evalon.model.{Action, Event, HistoryEntry, Message}

/**
 * Wraps the Agent trait as a Pekko actor, bridging actor messages to Future-based calls.
 *
 * Owns the conversation history (including the agent's own outgoing messages and tool work) and the
 * pending event buffer; passes the slice plus a target conversation to the agent on every step.
 * Self-driven: when input arrives and the actor is idle, it starts a step. Inputs received during
 * an in-flight step are accumulated and processed afterward.
 */
object EvaluatedAgent:

  /**
   * Outcome of an in-flight step, piped back to this actor. A `Failure` carries the cause so it can
   * be surfaced to the runner rather than swallowed.
   */
  case class AgentResult private[EvaluatedAgent] (result: Try[Action], conversation: String)

  /**
   * Pending work accumulated while a step is in flight.
   *
   * Conversations that need a reply are tracked as a set (de-duplicated). Events are accumulated as
   * a flat list — original batching is incidental and not preserved. `addressed` records whether
   * any of it was said to the agent in its own conversation: an observed message also queues a step
   * there, so the set alone can't tell.
   */
  private case class Pending(conversations: Set[String], events: List[Event], addressed: Boolean)

  private val NothingPending = Pending(Set.empty, Nil, addressed = false)

  private type Delivery = Participant.ReceiveMessage | Participant.Kickoff

  /** A delivered message and its conversation, with a kickoff read as the system's opening turn. */
  private def delivered(delivery: Delivery): (Message, String) = delivery match
    case Participant.ReceiveMessage(msg, conversation) => (msg, conversation)
    case Participant.Kickoff(conversation) => (Participant.KickoffMessage, conversation)

  /**
   * `agentName` is the participant's scenario key, which the runner counts deliveries under.
   * `ownConversation` is the one conversation it is in (see [[ScenarioLoader.evaluated]]): a step
   * woken by an observed event replies there.
   */
  def apply(
      agent: Agent,
      runner: ActorRef[ScenarioRunner.Command],
      agentName: String,
      ownConversation: String
  ): Behavior[Participant.Command | AgentResult] =
    Behaviors.setup { _ =>
      given reporter: IdleReporter = IdleReporter(agentName, runner)
      reporter.reportIdle() // steps only on deliveries
      idle(agent, runner, agentName, ownConversation, Nil)
    }

  private def idle(
      agent: Agent,
      runner: ActorRef[ScenarioRunner.Command],
      agentName: String,
      ownConversation: String,
      history: List[HistoryEntry]
  )(using reporter: IdleReporter): Behavior[Participant.Command | AgentResult] = Behaviors.receive {
    // Every delivery while idle starts a step, so idle is reported when that step finishes.
    case (ctx, delivery: Delivery) =>
      reporter.received()
      val (msg, conversation) = delivered(delivery)
      val newHistory =
        history :+ HistoryEntry.Turn(conversation, msg.sender, msg.content, msg.trace)
      startStep(
        agent,
        runner,
        agentName,
        ownConversation,
        newHistory,
        events = Nil,
        respondIn = conversation,
        addressed = conversation == ownConversation,
        NothingPending,
        ctx
      )

    case (ctx, Participant.ReceiveEvents(events)) =>
      reporter.received()
      val (newHistory, systemEvents) = absorbEvents(history, events)
      startStep(
        agent,
        runner,
        agentName,
        ownConversation,
        newHistory,
        events = systemEvents,
        respondIn = ownConversation,
        addressed = false,
        NothingPending,
        ctx
      )

    case (_, _: AgentResult) => Behaviors.same // stale result after state transition
  }

  /**
   * Split observed events: conversation_message events become history turns; other events stay as
   * system events. This keeps the agent's view of the world durable across steps.
   */
  private def absorbEvents(
      history: List[HistoryEntry],
      events: List[Event]
  ): (List[HistoryEntry], List[Event]) =
    val (convEvents, systemEvents) = events.partition(_.name == Event.ConversationMessage)
    val turns = convEvents.map { e =>
      val conv = e.data.get("conversation").flatMap(_.asString).getOrElse("unknown")
      val sender = e.data.get("sender").flatMap(_.asString).getOrElse("unknown")
      val content = e.data.get("content").flatMap(_.asString).getOrElse("")
      val trace = e.data.get("trace")
      HistoryEntry.Turn(conv, sender, content, trace)
    }
    (history ++ turns, systemEvents)

  /**
   * Append the agent's own outgoing action to history so future steps can see what the agent has
   * already done. Empty messages are skipped (consistent with the runner's filter).
   */
  private def recordAction(
      history: List[HistoryEntry],
      agentName: String,
      conversation: String,
      action: Action
  ): List[HistoryEntry] =
    action match
      case Action.End => history
      case Action.Send(message, toolInteractions) =>
        val toolEntries = toolInteractions.map(HistoryEntry.ToolUse(conversation, _))
        val msgEntry =
          if message.content.isEmpty then None
          else Some(HistoryEntry.Turn(conversation, agentName, message.content, message.trace))
        history ++ toolEntries ++ msgEntry

  private def generating(
      agent: Agent,
      runner: ActorRef[ScenarioRunner.Command],
      agentName: String,
      ownConversation: String,
      history: List[HistoryEntry],
      pending: Pending
  )(using reporter: IdleReporter): Behavior[Participant.Command | AgentResult] = Behaviors.receive {
    case (_, delivery: Delivery) =>
      reporter.received()
      val (msg, conversation) = delivered(delivery)
      val newHistory =
        history :+ HistoryEntry.Turn(conversation, msg.sender, msg.content, msg.trace)
      val newPending = pending.copy(
        conversations = pending.conversations + conversation,
        addressed = pending.addressed || conversation == ownConversation
      )
      generating(agent, runner, agentName, ownConversation, newHistory, newPending)

    case (_, Participant.ReceiveEvents(events)) =>
      reporter.received()
      val (newHistory, systemEvents) = absorbEvents(history, events)
      // Observed conversation messages become history, not pending events, so on their own they
      // would not trigger another step. Queue one in the agent's direct conversation (matching
      // idle's handling) so the agent gets to react to what it observed mid-step.
      val observedTurns = events.exists(_.name == Event.ConversationMessage)
      val newConversations =
        if observedTurns then pending.conversations + ownConversation
        else pending.conversations
      val newPending =
        pending.copy(conversations = newConversations, events = pending.events ++ systemEvents)
      generating(agent, runner, agentName, ownConversation, newHistory, newPending)

    case (ctx, AgentResult(Failure(e), _)) =>
      // A failed step is an infrastructure failure, not agent behavior. Surface it to the runner
      // so the run fails fast, instead of swallowing it as an empty send.
      ctx.log.error("Agent step failed", e)
      runner ! ScenarioRunner.ParticipantFailed(agentName, e)
      Behaviors.stopped

    case (ctx, AgentResult(Success(null), _)) =>
      // A future that completes with a null action is a broken step, not a real action. Surface it
      // as a step failure rather than letting the null reach recordAction as a MatchError.
      val e = NullPointerException("Agent.step future completed with a null action")
      ctx.log.error("Agent step returned a null action", e)
      runner ! ScenarioRunner.ParticipantFailed(agentName, e)
      Behaviors.stopped

    case (ctx, AgentResult(Success(action), conversation)) =>
      val normalized = action match
        case Action.Send(message, tools) =>
          Action.Send(message.copy(sender = agentName), tools)
        case Action.End => Action.End
      runner ! ScenarioRunner.ParticipantResponse(agentName, conversation, normalized)
      val newHistory = recordAction(history, agentName, conversation, normalized)

      pending.conversations.headOption match
        case Some(conv) =>
          startStep(
            agent,
            runner,
            agentName,
            ownConversation,
            newHistory,
            events = pending.events,
            respondIn = conv,
            addressed = pending.addressed,
            NothingPending.copy(conversations = pending.conversations - conv),
            ctx
          )
        case None if pending.events.nonEmpty =>
          startStep(
            agent,
            runner,
            agentName,
            ownConversation,
            newHistory,
            events = pending.events,
            respondIn = ownConversation,
            addressed = false,
            NothingPending,
            ctx
          )
        case None =>
          reporter.reportIdle()
          idle(agent, runner, agentName, ownConversation, newHistory)
  }

  private def startStep(
      agent: Agent,
      runner: ActorRef[ScenarioRunner.Command],
      agentName: String,
      ownConversation: String,
      history: List[HistoryEntry],
      events: List[Event],
      respondIn: String,
      addressed: Boolean,
      pending: Pending,
      ctx: ActorContext[Participant.Command | AgentResult]
  )(using IdleReporter): Behavior[Participant.Command | AgentResult] =
    ctx.pipeToSelf(safeStep(agent, agentName, history, events, respondIn, addressed))(
      AgentResult(_, respondIn)
    )
    generating(agent, runner, agentName, ownConversation, history, pending)

  /**
   * Invoke the agent's step, capturing a synchronous throw or a null result as a failed Future.
   * `pipeToSelf` only routes failures that reach it as a `Future`; a raw `Agent` that throws in
   * `step` before returning would otherwise escape the fail-fast path and kill the actor.
   */
  private def safeStep(
      agent: Agent,
      agentName: String,
      history: List[HistoryEntry],
      events: List[Event],
      respondIn: String,
      addressed: Boolean
  ): Future[Action] =
    try
      val result = agent.step(AgentStep(history, events, respondIn, addressed, agentName))
      if result == null then Future.failed(NullPointerException("Agent.step returned null"))
      else result
    catch case NonFatal(e) => Future.failed(e)
