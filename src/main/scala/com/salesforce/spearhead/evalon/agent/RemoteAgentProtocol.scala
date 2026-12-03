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

package com.salesforce.spearhead.evalon.agent

import io.circe.*
import io.circe.syntax.*

import com.salesforce.spearhead.evalon.model.{Action, Event, HistoryEntry, Text}

/**
 * Wire format for `POST /v1/step`.
 *
 * Mirrors the in-process `AgentStep`, plus the evaluated participant's prompt fields and a
 * `protocol_version`. The prompt fields are omitted when unset; `addressed` and `name` are always
 * sent. `name` is the sender of the agent's own turns in `history`, so a stateless server can tell
 * them apart from everyone else's.
 *
 * Version 2 added `addressed`, `name`, `template`, `persona` and `goal`. A version 1 request has
 * none of them, so a server that accepts both should read a missing `addressed` as true. A server
 * must ignore fields it doesn't know.
 */
case class StepRequest(
    protocolVersion: String,
    history: List[HistoryEntry],
    events: List[Event],
    respondIn: String,
    addressed: Boolean,
    name: String,
    prompt: RemoteAgent.Prompt = RemoteAgent.Prompt()
)

object StepRequest:
  val currentVersion: String = "2"

  given Encoder[StepRequest] = Encoder.instance { r =>
    Json
      .obj(
        "protocol_version" -> r.protocolVersion.asJson,
        "history" -> r.history.asJson,
        "events" -> r.events.asJson,
        "respond_in" -> r.respondIn.asJson,
        "addressed" -> r.addressed.asJson,
        "name" -> r.name.asJson,
        // Read here, not only in Prompt.of: a caller can build a Prompt with blank fields.
        "template" -> Text.present(r.prompt.template).asJson,
        "persona" -> Text.present(r.prompt.persona).asJson,
        "goal" -> Text.present(r.prompt.goal).asJson
      )
      .dropNullValues
  }

case class StepResponse(action: Action)

object StepResponse:
  given Decoder[StepResponse] = Decoder.instance { c =>
    c.downField("action").as[Action].map(StepResponse(_))
  }
