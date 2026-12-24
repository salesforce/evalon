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

package com.salesforce.spearhead.evalon.scenario

import java.nio.file.{Files, Path}

import io.circe.*
import io.circe.yaml.parser

import com.salesforce.spearhead.evalon.model.*

object ScenarioLoader:

  /** Participant names the harness uses itself, and why. */
  private val reservedNames = Map(
    Message.KickoffSender -> "the sender of the kickoff",
    "user" -> "an LLM API role",
    "assistant" -> "an LLM API role"
  )

  /**
   * The participant under test and the one conversation it replies in. Every check on the evaluated
   * participant lives here, so the runner and the validation can't disagree about who it is.
   */
  case class Evaluated(name: String, conversation: String)

  /** The scenario's evaluated participant, or why it doesn't have exactly one that can run. */
  def evaluated(scenario: Scenario): Either[String, Evaluated] =
    val names = scenario.participants
      .collect {
        case (name, p) if p.participantType == ParticipantType.Evaluated => name
      }
      .toList
      .sorted
    names match
      case Nil =>
        Left(
          "Scenario has no evaluated participant, so there is nothing to test. " +
            "Give the agent under test `type: evaluated`."
        )
      case name :: Nil =>
        // Observed conversations don't count: the agent reads them but can't post there.
        scenario.conversations.filter(_.between.contains(name)).map(_.name) match
          case conversation :: Nil => Right(Evaluated(name, conversation))
          case Nil =>
            Left(
              s"Evaluated participant $name is in no conversation, so it can never reply. " +
                "Add it to one conversation's `between` (observing a conversation doesn't count)."
            )
          case several =>
            // The agent can't choose where to post: it replies where it was addressed, and a
            // step woken by an observed event would reply in an arbitrary one of them.
            Left(
              s"Evaluated participant $name is in ${several.size} conversations " +
                s"(${several.sorted.mkString(", ")}), but an evaluated participant can reply in " +
                "only one. Keep one and observe the others; " +
                "see https://github.com/salesforce/evalon/issues/33."
            )
      case several =>
        // The runner would run every evaluated participant as one: one name, one conversation,
        // one shared Agent. Reject the scenario rather than misattribute its messages.
        Left(
          s"Scenario has ${several.size} evaluated participants (${several.mkString(", ")}), " +
            "but only one evaluated participant is supported. Make the others simulated."
        )

  /**
   * Checks a scenario for configurations that can't be simulated, or that crash or misclassify
   * failures at runtime, returning the evaluated participant. Run by `ScenarioRunner`, which
   * simulates without judging.
   */
  def validateSimulation(scenario: Scenario): Either[String, Evaluated] =
    for
      _ <- validateParticipantNames(scenario)
      _ <- validateEventSourceNames(scenario)
      _ <- validateEmittedEventNames(scenario)
      _ <- validateConversationNames(scenario)
      _ <- validateConversationMembers(scenario)
      _ <- validateInitiators(scenario)
      _ <- validateObservations(scenario)
      _ <- validateEmits(scenario)
      agent <- evaluated(scenario)
    yield agent

  /**
   * [[validateSimulation]], plus the checks for judging the run. Run by {@link #load} and again by
   * {@code EvalonRunner} before a simulation starts, so scenarios built directly in code are
   * covered too.
   */
  def validateScenario(scenario: Scenario): Either[String, Unit] =
    for
      _ <- validateSimulation(scenario)
      _ <- validateEvalCriteria(scenario)
    yield ()

  private def validateParticipantNames(scenario: Scenario): Either[String, Unit] =
    // Checked here, not in the decoder, so a scenario built in code can't use them either. The
    // runner names participants by their key, so the key is what's checked.
    val reserved = scenario.participants.keys.toList.sorted.collect {
      case name if reservedNames.contains(name) => s"'$name' (${reservedNames(name)})"
    }
    if reserved.nonEmpty then
      Left(
        s"Participant name(s) reserved for the harness: ${reserved.mkString(", ")}. " +
          "Choose different names."
      )
    else Right(())

  private def validateConversationNames(scenario: Scenario): Either[String, Unit] =
    // The runner routes by conversation name: a message is delivered to every participant in a
    // conversation of that name. Two conversations with one name merge, so a message reaches
    // participants of the other conversation too. A missing name decodes as "", which collides the
    // same way, and a name that shows nothing (see [[Text.isBlank]]) is no name either. An event source with a conversation's name makes the name ambiguous as an
    // observation target.
    val names = scenario.conversations.map(_.name)
    val unnamed = names.count(Text.isBlank)
    val repeated = names.filterNot(Text.isBlank).groupBy(identity).collect {
      case (name, uses) if uses.size > 1 => name
    }
    val sharedWithSources = names.toSet.intersect(scenario.eventSources.map(_.name).toSet)
    if unnamed > 0 then
      Left(s"$unnamed conversation(s) have no name. Every conversation needs a unique name.")
    else if repeated.nonEmpty then
      Left(
        s"Conversation name(s) used more than once: ${repeated.toList.sorted.mkString(", ")}. " +
          "Messages are routed by name, so conversations with one name would merge."
      )
    else if sharedWithSources.nonEmpty then
      Left(
        s"Name(s) used by both a conversation and an event source: " +
          s"${sharedWithSources.toList.sorted.mkString(", ")}. An observation of that name would " +
          "be ambiguous."
      )
    else Right(())

  private def validateConversationMembers(scenario: Scenario): Either[String, Unit] =
    // The runner spawns only declared participants, so an undeclared name in `between` (usually a
    // typo) is nobody: nothing is delivered to it, and a kickoff for it never starts the
    // conversation. Checking `between` also covers an initiator with the same typo.
    val unknown = for
      conv <- scenario.conversations
      member <- conv.between.distinct
      if !scenario.participants.contains(member)
    yield s"${conv.name}: $member"
    if unknown.nonEmpty then
      Left(
        s"Conversation member(s) that are not participants: ${unknown.mkString(", ")}. " +
          s"Declared participants: ${scenario.participants.keys.toList.sorted.mkString(", ")}."
      )
    else Right(())

  private def validateObservations(scenario: Scenario): Either[String, Unit] =
    // An observation with an unknown observer, an unknown target, or no target does nothing:
    // the runner looks each name up and skips misses. In an assist scenario the agent would never
    // see the chat it assists with, and the run would still be judged. A target is a conversation
    // or an event source, whose emitted events observers receive.
    val targets = scenario.conversations.map(_.name).toSet ++ scenario.eventSources.map(_.name)
    val problems = scenario.observations.flatMap { obs =>
      val observer =
        if scenario.participants.contains(obs.participant) then Nil
        else List(s"observer ${obs.participant} is not a participant")
      val observed =
        if obs.observes.isEmpty then List(s"${obs.participant} observes nothing")
        else
          obs.observes.distinct.filterNot(targets).map { target =>
            s"${obs.participant} observes $target, which is not a conversation or event source"
          }
      observer ++ observed
    }
    if problems.nonEmpty then
      Left(
        s"Observation(s) that would do nothing: ${problems.mkString("; ")}. " +
          "Check the names against `participants`, `conversations` and `event_sources`, and " +
          "that each observation lists what it observes under `observes`."
      )
    else Right(())

  private def validateEmits(scenario: Scenario): Either[String, Unit] =
    // The runner delivers only the event names a source declares, so a source that declares none,
    // or a blank one, can never deliver anything, though it still makes an LLM call per message.
    // Numbered from 1, like eval criteria, since the entry has no usable name.
    val problems = scenario.eventSources.sortBy(_.name).flatMap { source =>
      if source.emits.isEmpty then List(s"${source.name} declares no events")
      else
        source.emits.zipWithIndex.collect {
          case (emit, i) if Text.isBlank(emit.event) =>
            s"${source.name}: emit ${i + 1} has no event"
        }
    }
    if problems.nonEmpty then
      Left(
        s"Event source(s) that could never deliver an event: ${problems.mkString("; ")}. " +
          "Only event names a source lists under `emits` reach observers, so list each one " +
          "as `- event: <name>`."
      )
    else Right(())

  private def validateInitiators(scenario: Scenario): Either[String, Unit] =
    // The runner sends the kickoff to the initiator, wherever it is. One outside the conversation
    // would open a conversation it isn't in (an evaluated agent replies where it was addressed).
    // Members are already checked to be participants, so an initiator in `between` is one too.
    val outside = for
      conv <- scenario.conversations
      initiator <- conv.initiatedBy
      if !conv.between.contains(initiator)
    yield s"${conv.name} is initiated by $initiator, who is not in its between list"
    if outside.nonEmpty then
      Left(
        s"Conversation initiator(s) outside their conversation: ${outside.mkString("; ")}. " +
          "Add the initiator to `between`, or initiate with a participant who is in it."
      )
    else Right(())

  private def validateEvalCriteria(scenario: Scenario): Either[String, Unit] =
    // The judge would make no calls and score the run 0.0, failed: an incomplete scenario that
    // looks like a failing agent.
    if scenario.evalCriteria.isEmpty then
      Left(
        "Scenario has no eval_criteria, so every run would score 0 and fail. " +
          "Add at least one criterion."
      )
    else
      // The description is what the judge applies; an empty one (`[{}]`, `[""]`) still counts
      // toward the list, so check each. Numbered from 1, since a blank criterion may have no name.
      val blank = scenario.evalCriteria.zipWithIndex.collect {
        case (c, i) if Text.isBlank(c.description) =>
          val name = if Text.isBlank(c.name) then "" else s" (${c.name.trim})"
          s"criterion ${i + 1}$name"
      }
      if blank.nonEmpty then
        Left(
          (blank match
            case one :: Nil => s"Eval $one has no description. "
            case several => s"Eval criteria have no description: ${several.mkString(", ")}. "
          ) + "The description is what the judge checks the transcript against."
        )
      else Right(())

  private def validateEventSourceNames(scenario: Scenario): Either[String, Unit] =
    val participantNames = scenario.participants.keySet
    val eventSourceNames = scenario.eventSources.map(_.name).toSet
    val collisions = participantNames.intersect(eventSourceNames)
    if collisions.nonEmpty then
      Left(
        s"Event source name(s) collide with participant name(s): ${collisions.mkString(", ")}. " +
          "Event sources and participants must have distinct names to avoid failure misclassification."
      )
    else Right(())

  private def validateEmittedEventNames(scenario: Scenario): Either[String, Unit] =
    val reserved = for
      source <- scenario.eventSources
      emit <- source.emits
      if Event.ReservedNames.contains(emit.event)
    yield s"${source.name}: ${emit.event}"
    if reserved.nonEmpty then
      Left(
        s"Event source(s) declare reserved event name(s): ${reserved.mkString(", ")}. " +
          s"${Event.ReservedNames.toList.sorted.mkString(", ")} are sent by the harness itself."
      )
    else Right(())

  def load(path: Path): Either[String, Scenario] =
    val yamlString = Files.readString(path)
    for
      json <- parser.parse(yamlString).left.map(_.getMessage)
      scenario <- decodeScenario(json)
      _ <- validateScenario(scenario)
    yield scenario

  private def decodeScenario(json: Json): Either[String, Scenario] =
    val c = json.hcursor
    for
      name <- c.downField("name").as[String].left.map(_.getMessage)
      description <- c.downField("description").as[String].left.map(_.getMessage)
      participants <- decodeParticipants(c.downField("participants"))
      conversations <- decodeConversations(c.downField("conversations"))
      observations <- decodeObservations(c.downField("observations"))
      eventSources <- decodeEventSources(c.downField("event_sources"))
      context = c.downField("context").focus.getOrElse(Json.obj())
      evalCriteria <- decodeEvalCriteria(c.downField("eval_criteria"))
      evalPromptTemplate <- optionalTextField(
        c,
        "eval_prompt_template",
        "Scenario",
        proseHint("eval_prompt_template")
      )
      maxTurns <- decodeMaxTurns(c)
    yield Scenario(
      name = name,
      description = description,
      participants = participants,
      conversations = conversations,
      observations = observations,
      eventSources = eventSources,
      context = context,
      evalCriteria = evalCriteria,
      evalPromptTemplate = evalPromptTemplate,
      maxTurns = maxTurns
    )

  private def decodeParticipants(cursor: ACursor): Either[String, Map[String, ParticipantConfig]] =
    cursor.focus match
      case None => Right(Map.empty)
      case Some(json) =>
        json.as[Map[String, Json]].left.map(_.getMessage).flatMap { map =>
          val results = map.map { (name, pJson) =>
            val c = pJson.hcursor
            for
              participantType <- decodeParticipantType(c, name)
              responseSpeed <- decodeResponseSpeed(c, name)
              persona <- optionalText(c, name, "persona", proseHint("persona"))
              goal <- optionalText(c, name, "goal", proseHint("goal"))
              template <- optionalText(c, name, "template", proseHint("template"))
              endpoint <- optionalText(
                c,
                name,
                "endpoint",
                "Write the URL as text, e.g. `endpoint: https://agent.example.com`."
              )
            yield name -> ParticipantConfig(
              name = name,
              participantType = participantType,
              persona = persona.getOrElse(""),
              goal = goal.getOrElse(""),
              template = template,
              endpoint = endpoint,
              responseSpeed = responseSpeed
            )
          }
          results.foldLeft(
            Right(Map.empty[String, ParticipantConfig]): Either[
              String,
              Map[String, ParticipantConfig]
            ]
          ) {
            case (Left(e), _) => Left(e)
            case (_, Left(e)) => Left(e)
            case (Right(acc), Right(pair)) => Right(acc + pair)
          }
        }

  /**
   * A participant's text field: absent, empty or blank (see [[Text.isBlank]]), quoted or not, is no
   * value, but anything else that isn't text is an error. Read leniently, a template written as a
   * list would be dropped, and the agent would silently get the default prompt. Read literally,
   * `endpoint: ""` would count as configured and point the run at no server.
   */
  private def optionalText(
      c: HCursor,
      participant: String,
      field: String,
      hint: String
  ): Either[String, Option[String]] =
    optionalTextField(c, field, s"Participant $participant", hint)

  private def optionalTextField(
      c: HCursor,
      field: String,
      where: String,
      hint: String
  ): Either[String, Option[String]] =
    c.downField(field).focus match
      case None => Right(None)
      case Some(json) if json.isNull => Right(None)
      case Some(json) =>
        // The value stays out of the error: it reaches stderr and CI logs, and a misplaced
        // object (an endpoint with headers, say) can hold a credential.
        json.asString
          .map(text => Option.unless(Text.isBlank(text))(text))
          .toRight(s"$where's `$field` must be text, got ${json.name.toLowerCase}. $hint")

  private def proseHint(field: String) =
    s"For several lines, use a block scalar (`$field: |`)."

  private def decodeParticipantType(
      c: HCursor,
      participant: String
  ): Either[String, ParticipantType] =
    c.downField("type").focus match
      case None => Right(ParticipantType.Simulated)
      case Some(json) if json.isNull => Right(ParticipantType.Simulated)
      case Some(json) =>
        json.asString match
          case None =>
            Left(
              s"Participant $participant's `type` must be text, got ${json.name.toLowerCase}. " +
                "Write `evaluated`, `simulated`, or `custom`."
            )
          case Some(s) =>
            s match
              case "evaluated" => Right(ParticipantType.Evaluated)
              case "custom" => Right(ParticipantType.Custom)
              case "simulated" => Right(ParticipantType.Simulated)
              case _ =>
                Left(
                  s"Participant $participant's `type` must be one of evaluated, simulated, or custom."
                )

  private def decodeResponseSpeed(
      c: HCursor,
      participant: String
  ): Either[String, Option[ResponseSpeed]] =
    c.downField("response_speed").focus match
      case None => Right(None)
      case Some(json) if json.isNull => Right(None)
      case Some(json) =>
        json.asString match
          case None =>
            Left(
              s"Participant $participant's `response_speed` must be text, got ${json.name.toLowerCase}. " +
                "Write `fast`, `medium`, or `slow`."
            )
          case Some(s) =>
            s match
              case "fast" => Right(Some(ResponseSpeed.Fast))
              case "medium" => Right(Some(ResponseSpeed.Medium))
              case "slow" => Right(Some(ResponseSpeed.Slow))
              case _ =>
                Left(
                  s"Participant $participant's `response_speed` must be one of fast, medium, or slow."
                )

  private def decodeMaxTurns(c: HCursor): Either[String, Int] =
    c.downField("max_turns").focus match
      case None => Right(20)
      case Some(json) if json.isNull => Right(20)
      case Some(json) =>
        json
          .as[Int]
          .left
          .map(_ => s"Scenario's `max_turns` must be an integer, got ${json.name.toLowerCase}.")

  private def decodeConversations(cursor: ACursor): Either[String, List[ConversationConfig]] =
    cursor.focus match
      case None => Right(Nil)
      case Some(json) =>
        json.as[List[Json]].left.map(_.getMessage).flatMap { list =>
          list.zipWithIndex
            .foldLeft(Right(Nil): Either[String, List[ConversationConfig]]) { case (acc, (j, i)) =>
              acc.flatMap(convs => decodeConversation(j.hcursor, i + 1).map(convs :+ _))
            }
        }

  private def conversationLabel(c: HCursor, index: Int): String =
    c.downField("name").as[String].toOption.filterNot(Text.isBlank) match
      case Some(name) => s"conversation $name"
      case None => s"conversation $index"

  private def decodeConversation(c: HCursor, index: Int): Either[String, ConversationConfig] =
    val label = conversationLabel(c, index)
    for
      between <- decodeBetween(c, label)
      initiatedBy <- optionalConversationField(c, label, "initiated_by")
    yield ConversationConfig(
      name = c.downField("name").as[String].getOrElse(""),
      between = between,
      initiatedBy = initiatedBy
    )

  private def decodeBetween(c: HCursor, label: String): Either[String, List[String]] =
    c.downField("between").focus match
      case None => Right(Nil)
      case Some(json) if json.isNull => Right(Nil)
      case Some(json) =>
        json
          .as[List[String]]
          .left
          .map(_ =>
            s"$label's `between` must be a list, got ${json.name.toLowerCase}. " +
              "Write members as `between: [end_user, agent]`."
          )

  private def optionalConversationField(
      c: HCursor,
      label: String,
      field: String
  ): Either[String, Option[String]] =
    c.downField(field).focus match
      case None => Right(None)
      case Some(json) if json.isNull => Right(None)
      case Some(json) =>
        json.asString
          .map(Option(_))
          .toRight(s"$label's `$field` must be text, got ${json.name.toLowerCase}.")

  private def decodeObservations(cursor: ACursor): Either[String, List[ObservationConfig]] =
    cursor.focus match
      case None => Right(Nil)
      case Some(json) =>
        json.as[List[Json]].left.map(_.getMessage).map { list =>
          list.map { j =>
            val c = j.hcursor
            ObservationConfig(
              participant = c.downField("participant").as[String].getOrElse(""),
              observes = c.downField("observes").as[List[String]].getOrElse(Nil)
            )
          }
        }

  private def decodeEventSources(cursor: ACursor): Either[String, List[EventSourceConfig]] =
    cursor.focus match
      case None => Right(Nil)
      case Some(json) =>
        json.as[Map[String, Json]].left.map(_.getMessage).flatMap { map =>
          val sources = map.toList.map { (name, esJson) =>
            val c = esJson.hcursor
            // A missing `emits` is no events, which validation rejects. One that isn't a list is
            // an error here: read leniently, it would become no events too, and the message would
            // blame a source that does list them. The value stays out of the error (see
            // optionalText).
            val emitsJson = c.downField("emits").focus.filterNot(_.isNull) match
              case None => Right(Nil)
              case Some(json) =>
                json.asArray
                  .map(_.toList)
                  .toRight(
                    s"Event source $name's `emits` must be a list, got ${json.name.toLowerCase}. " +
                      "Write each event as `- event: <name>`."
                  )
            emitsJson.map { list =>
              val emits = list.map { ej =>
                val ec = ej.hcursor
                EventEmitConfig(
                  event = ec.downField("event").as[String].getOrElse(""),
                  schema = ec.downField("schema").as[Map[String, String]].getOrElse(Map.empty)
                )
              }
              EventSourceConfig(
                name = name,
                sourceType = c.downField("type").as[String].getOrElse("simulated"),
                description = c.downField("description").as[String].getOrElse(""),
                emits = emits,
                className = c.downField("class_name").as[String].toOption
              )
            }
          }
          sources.foldLeft(Right(Nil): Either[String, List[EventSourceConfig]]) { (acc, s) =>
            acc.flatMap(list => s.map(list :+ _))
          }
        }

  private def decodeEvalCriteria(cursor: ACursor): Either[String, List[EvalCriterion]] =
    cursor.focus match
      case None => Right(Nil)
      case Some(json) =>
        json.as[List[Json]].left.map(_.getMessage).flatMap { list =>
          list.zipWithIndex.foldLeft(Right(Nil): Either[String, List[EvalCriterion]]) {
            case (acc, (j, i)) =>
              acc.flatMap(cs => decodeEvalCriterion(j, i + 1).map(cs :+ _))
          }
        }

  private def criterionLabel(c: HCursor, index: Int): String = s"criterion $index"

  private def decodeEvalCriterion(json: Json, index: Int): Either[String, EvalCriterion] =
    json.asString match
      case Some(desc) =>
        Right(
          EvalCriterion(
            name = desc,
            description = desc,
            criterionType = CriterionType.Binary,
            requireToolCall = false
          )
        )
      case None =>
        val c = json.hcursor
        val label = criterionLabel(c, index)
        for
          criterionType <- decodeCriterionType(c)
          requireToolCall <- decodeOptionalBoolean(c, label, "require_tool_call", default = false)
          passThreshold <- decodeOptionalDouble(c, label, "pass_threshold")
          weight <- decodeWeight(c, label)
        yield EvalCriterion(
          name = c.downField("name").as[String].toOption.getOrElse(""),
          description = c.downField("description").as[String].toOption.getOrElse(""),
          criterionType = criterionType,
          requireToolCall = requireToolCall,
          passThreshold = passThreshold,
          weight = weight
        )

  private def decodeOptionalBoolean(
      c: HCursor,
      label: String,
      field: String,
      default: Boolean
  ): Either[String, Boolean] =
    c.downField(field).focus match
      case None => Right(default)
      case Some(json) if json.isNull => Right(default)
      case Some(json) =>
        json
          .as[Boolean]
          .left
          .map(_ => s"$label's `$field` must be boolean, got ${json.name.toLowerCase}.")

  private def decodeOptionalDouble(
      c: HCursor,
      label: String,
      field: String
  ): Either[String, Option[Double]] =
    c.downField(field).focus match
      case None => Right(None)
      case Some(json) if json.isNull => Right(None)
      case Some(json) =>
        json.as[Double].toOption match
          case Some(value) => Right(Some(value))
          case None =>
            Left(s"$label's `$field` must be a number, got ${json.name.toLowerCase}.")

  private def decodeWeight(c: HCursor, label: String): Either[String, Double] =
    c.downField("weight").focus match
      case None => Right(1.0)
      case Some(json) if json.isNull => Right(1.0)
      case Some(json) =>
        json
          .as[Double]
          .toOption
          .toRight(
            s"$label's `weight` must be a number, got ${json.name.toLowerCase}."
          )

  private def decodeCriterionType(c: HCursor): Either[String, CriterionType] =
    c.downField("criterion_type").as[String].toOption match
      case None => Right(CriterionType.Binary)
      case Some(s) =>
        s.trim.toLowerCase match
          case "binary" => Right(CriterionType.Binary)
          case "scored" => Right(CriterionType.Scored)
          case "rubric" => Right(CriterionType.Rubric)
          case other =>
            Left(s"Unknown criterion type '$other' (expected binary, scored, or rubric)")
