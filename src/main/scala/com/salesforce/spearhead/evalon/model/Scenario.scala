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

package com.salesforce.spearhead.evalon.model

import io.circe.*

enum ParticipantType:
  case Simulated, Evaluated, Custom

enum ResponseSpeed:
  case Fast, Medium, Slow

enum CriterionType:
  case Binary, Scored, Rubric

case class ParticipantConfig(
    name: String,
    participantType: ParticipantType = ParticipantType.Simulated,
    persona: String = "",
    goal: String = "",
    template: Option[String] = None,
    endpoint: Option[String] = None,
    responseSpeed: Option[ResponseSpeed] = None
)

case class ConversationConfig(
    name: String,
    between: List[String],
    initiatedBy: Option[String] = None
)

case class ObservationConfig(
    participant: String,
    observes: List[String]
)

case class EventEmitConfig(
    event: String,
    schema: Map[String, String] = Map.empty
)

case class EventSourceConfig(
    name: String,
    sourceType: String, // "simulated" or "custom"
    description: String = "",
    emits: List[EventEmitConfig] = Nil,
    className: Option[String] = None
)

case class EvalCriterion(
    name: String,
    description: String,
    criterionType: CriterionType,
    requireToolCall: Boolean,
    passThreshold: Option[Double] = None,
    weight: Double = 1.0
)

object Text:

  /**
   * Whether `text` is null or shows nothing: only whitespace, including the no-break and
   * ideographic spaces that `String.trim` and `String.isBlank` keep, invisible format characters
   * such as the zero-width space, and ISO control characters such as NUL and next line (U+0085). A
   * criterion description like that gives the judge nothing to check the transcript against, and a
   * conversation name like that is no name.
   */
  def isBlank(text: String): Boolean =
    text == null || text.codePoints.allMatch(c =>
      Character.isWhitespace(c) || Character.isSpaceChar(c) || Character.isISOControl(c) ||
        Character.getType(c) == Character.FORMAT
    )

  /**
   * An optional text field's value, trimmed, or `None` if it is absent or blank. The loader already
   * drops blank values, but a scenario built in code doesn't go through it, so every reader of an
   * optional field goes through this.
   */
  def present(value: Option[String]): Option[String] = value.filterNot(isBlank).map(_.trim)

case class Scenario(
    name: String,
    description: String,
    participants: Map[String, ParticipantConfig],
    conversations: List[ConversationConfig],
    observations: List[ObservationConfig] = Nil,
    eventSources: List[EventSourceConfig] = Nil,
    context: Json = Json.obj(),
    evalCriteria: List[EvalCriterion] = Nil,
    evalPromptTemplate: Option[String] = None,
    maxTurns: Int = 20
)
