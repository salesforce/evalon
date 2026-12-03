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
import com.salesforce.spearhead.evalon.model.{Action, Event, HistoryEntry}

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

  /** A delivery to the agent in its own conversation, as a history entry, and that conversation. */
  private def delivered(delivery: Delivery): (HistoryEntry, String) = delivery match
    case Participant.ReceiveMessage(msg, conversation) =>
      (HistoryEntry.Turn(conversation, msg.sender, msg.content, msg.trace), conversation)
    case Participant.Kickoff(conversation) => (HistoryEntry.Kickoff(conversation), conversation)

  private def observed(obs: Participant.ReceiveObserved): HistoryEntry =
    HistoryEntry.Turn(obs.conversation, obs.message.sender, obs.message.content, obs.message.trace)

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
      val (entry, conversation) = delivered(delivery)
      startStep(
        agent,
        runner,
        agentName,
        ownConversation,
        history :+ entry,
        events = Nil,
        respondIn = conversation,
        addressed = conversation == ownConversation,
        NothingPending,
        ctx
      )

    // An observed message is history, not an event, but the agent still gets to react to it: in
    // its own conversation, unaddressed.
    case (ctx, obs: Participant.ReceiveObserved) =>
      reporter.received()
      startStep(
        agent,
        runner,
        agentName,
        ownConversation,
        history :+ observed(obs),
        events = Nil,
        respondIn = ownConversation,
        addressed = false,
        NothingPending,
        ctx
      )

    case (ctx, Participant.ReceiveEvents(events)) =>
      reporter.received()
      startStep(
        agent,
        runner,
        agentName,
        ownConversation,
        history,
        events = events,
        respondIn = ownConversation,
        addressed = false,
        NothingPending,
        ctx
      )

    case (_, _: AgentResult) => Behaviors.same // stale result after state transition
  }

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
      val (entry, conversation) = delivered(delivery)
      val newPending = pending.copy(
        conversations = pending.conversations + conversation,
        addressed = pending.addressed || conversation == ownConversation
      )
      generating(agent, runner, agentName, ownConversation, history :+ entry, newPending)

    case (_, obs: Participant.ReceiveObserved) =>
      reporter.received()
      // History, not a pending event, so on its own it wouldn't trigger another step. Queue one in
      // the agent's own conversation, as idle does, so the agent gets to react to it.
      val newPending = pending.copy(conversations = pending.conversations + ownConversation)
      generating(agent, runner, agentName, ownConversation, history :+ observed(obs), newPending)

    case (_, Participant.ReceiveEvents(events)) =>
      reporter.received()
      val newPending = pending.copy(events = pending.events ++ events)
      generating(agent, runner, agentName, ownConversation, history, newPending)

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
