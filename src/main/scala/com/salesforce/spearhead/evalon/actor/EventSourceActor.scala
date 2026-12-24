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

import scala.util.control.NonFatal
import scala.util.{Failure, Success}

import io.circe.*
import io.circe.parser.*
import io.circe.syntax.*
import org.apache.pekko.actor.typed.scaladsl.Behaviors
import org.apache.pekko.actor.typed.{ActorRef, Behavior}

import com.salesforce.spearhead.evalon.llm.{ChatMessage, Llm}
import com.salesforce.spearhead.evalon.model.{Event, EventSourceConfig, TranscriptEntry}

/**
 * Event source actor — observes simulation traffic and emits derived events.
 *
 * Simulated event sources use an LLM to reason about whether new events should be fired.
 *
 * Idle detection: an event source must report idle (see [[IdleReporter]]) only when it won't emit
 * anything unless the runner sends it something new. This one reports when it starts, when its last
 * in-flight LLM call finishes, and after an update that starts no call. A source that can emit on
 * its own (a timer or an external feed, say) must never report idle, not even at start: the runner
 * counts a source that has never reported as busy, so the run can't end as idle and falls back to
 * the simulation timeout, which is safe.
 */
object EventSourceActor:

  sealed trait Command
  case class SimulationUpdate(entry: TranscriptEntry) extends Command

  // Internal
  private case class EmissionResult(events: List[Event]) extends Command
  private case class EmissionFailed(cause: Throwable) extends Command

  def apply(
      config: EventSourceConfig,
      llm: Llm,
      runner: ActorRef[ScenarioRunner.Command]
  ): Behavior[Command] = Behaviors.setup { _ =>
    val reporter = IdleReporter(config.name, runner)
    reporter.reportIdle() // passive: nothing to emit until the runner sends an update
    simulated(config, llm, runner, Vector.empty, inFlight = 0, reporter)
  }

  private val systemPromptTemplate: String =
    """You are a simulated event source in a scenario simulation.

You represent: {description}

You can emit these event types:
{emits}

You observe all messages and events in the simulation. Based on what you observe, decide if any events should be fired. Respond with a JSON array of events to emit, or an empty array if none.

Format: [{"name": "event_type", "data": {"key": "value"}}]

Only emit events when clearly warranted by observed activity. Do not emit events proactively without cause."""

  /**
   * Decode a simulated event source's LLM reply. A blank reply, malformed JSON, a non-array top
   * level, or any invalid entry fails fast with the source name and a decoding reason.
   */
  def decodeEmissions(sourceName: String, text: String): List[Event] =
    val trimmed = Option(text).fold("")(_.trim)
    if trimmed.isEmpty then
      throw IllegalArgumentException(s"Event source '$sourceName': reply is blank")

    val json = parse(trimmed).fold(
      err =>
        throw IllegalArgumentException(
          s"Event source '$sourceName': malformed JSON: ${err.message}"
        ),
      identity
    )

    if !json.isArray then
      throw IllegalArgumentException(s"Event source '$sourceName': expected top-level JSON array")

    json.asArray.get.zipWithIndex.map { case (entry, index) =>
      decodeEventEntry(sourceName, index, entry)
    }.toList

  private def decodeEventEntry(sourceName: String, index: Int, entry: Json): Event =
    if !entry.isObject then
      throw IllegalArgumentException(
        s"Event source '$sourceName': entry $index must be a JSON object"
      )
    val c = entry.hcursor
    val name =
      c.downField("name").as[String] match
        case Right(n) => n
        case Left(_) if c.downField("name").failed =>
          throw IllegalArgumentException(
            s"Event source '$sourceName': entry $index is missing string field 'name'"
          )
        case Left(err) =>
          throw IllegalArgumentException(
            s"Event source '$sourceName': entry $index has invalid 'name': ${err.message}"
          )
    val data =
      c.downField("data").as[Map[String, Json]] match
        case Right(d) => d
        case Left(_) if c.downField("data").failed =>
          throw IllegalArgumentException(
            s"Event source '$sourceName': entry $index is missing object field 'data'"
          )
        case Left(err) =>
          throw IllegalArgumentException(
            s"Event source '$sourceName': entry $index has invalid 'data': ${err.message}"
          )
    Event(name, data)

  private def simulated(
      config: EventSourceConfig,
      llm: Llm,
      runner: ActorRef[ScenarioRunner.Command],
      observedEntries: Vector[TranscriptEntry],
      inFlight: Int,
      reporter: IdleReporter
  ): Behavior[Command] = Behaviors.receive { (context, message) =>
    message match
      case SimulationUpdate(entry) =>
        reporter.received()
        val updated = observedEntries :+ entry

        // Only reason about events when we see a new message (not tool results, etc.)
        if entry.message.isDefined then
          val emitsDesc = config.emits
            .map { e =>
              s"- ${e.event}: ${e.schema.map((k, v) => s"$k: $v").mkString(", ")}"
            }
            .mkString("\n")

          val systemPrompt = systemPromptTemplate
            .replace("{description}", config.description)
            .replace("{emits}", emitsDesc)

          val activityLog = updated
            .flatMap { e =>
              e.message
                .map { m =>
                  val trace = m.trace.map(j => s" ${j.noSpaces}").getOrElse("")
                  s"[${m.sender}]: ${m.content}$trace"
                }
                .orElse(e.event.map(ev => s"[event: ${ev.name}] ${ev.data.asJson.noSpaces}"))
            }
            .mkString("\n")

          val userPrompt = s"Activity so far:\n$activityLog\n\nShould any events be emitted?"
          context.pipeToSelf(llm.completeAsync(systemPrompt, List(ChatMessage.user(userPrompt)))) {
            case Success(response) =>
              try EmissionResult(decodeEmissions(config.name, Option(response).getOrElse("")))
              catch case NonFatal(e) => EmissionFailed(e)
            case Failure(e) =>
              EmissionFailed(e)
          }
          simulated(config, llm, runner, updated, inFlight + 1, reporter)
        else
          if inFlight == 0 then reporter.reportIdle()
          simulated(config, llm, runner, updated, inFlight, reporter)

      case EmissionResult(events) =>
        // The emission is sent first, so the runner delivers it before it sees the idle report.
        if events.nonEmpty then runner ! ScenarioRunner.EventSourceEmission(config.name, events)
        if inFlight == 1 then reporter.reportIdle()
        simulated(config, llm, runner, observedEntries, inFlight - 1, reporter)

      case EmissionFailed(cause) =>
        // A failed event-source LLM call is a broken harness. Fail the run fast rather than
        // silently emitting nothing.
        context.log.error("Event source LLM call failed: {}", config.name, cause)
        runner ! ScenarioRunner.ParticipantFailed(config.name, cause)
        Behaviors.stopped
  }
