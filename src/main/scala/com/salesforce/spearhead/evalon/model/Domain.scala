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
import io.circe.syntax.*

/**
 * Signal constants used in prompts and checked by the simulator/agent. `NoAction` is the built-in
 * `ClaudeAgent`'s reply for "nothing to add"; it tells the model so itself, so scenario prompts
 * don't mention it.
 */
object Signals:
  val NoAction = "[NO_ACTION]"
  val End = "[END]"

case class Message(sender: String, content: String, trace: Option[Json] = None)

object Message:

  /**
   * The sender of the kickoff, the runner's opening turn, as it appears in a history. No
   * participant may have this name, or an agent couldn't tell the kickoff from that participant's
   * messages.
   */
  val KickoffSender = "system"

  given Encoder[Message] = Encoder.instance { m =>
    val base = Json.obj("sender" -> m.sender.asJson, "content" -> m.content.asJson)
    m.trace.fold(base)(t => base.deepMerge(Json.obj("trace" -> t)))
  }
  given Decoder[Message] = Decoder.instance { c =>
    for
      sender <- c.downField("sender").as[String]
      content <- c.downField("content").as[String]
      trace <- c.get[Option[Json]]("trace")
    yield Message(sender, content, trace)
  }

case class ToolCall(toolName: String, arguments: Map[String, Json])

object ToolCall:
  given Encoder[ToolCall] = Encoder.instance { tc =>
    Json.obj("tool_name" -> tc.toolName.asJson, "arguments" -> tc.arguments.asJson)
  }
  given Decoder[ToolCall] = Decoder.instance { c =>
    for
      toolName <- c.downField("tool_name").as[String]
      arguments <- c.downField("arguments").as[Map[String, Json]]
    yield ToolCall(toolName, arguments)
  }

case class ToolResult(
    toolName: String,
    arguments: Map[String, Json],
    result: Json,
    error: Option[String] = None
)

object ToolResult:
  given Encoder[ToolResult] = Encoder.instance { tr =>
    val base = Json.obj(
      "tool_name" -> tr.toolName.asJson,
      "arguments" -> tr.arguments.asJson,
      "result" -> tr.result
    )
    tr.error.fold(base)(e => base.deepMerge(Json.obj("error" -> e.asJson)))
  }
  given Decoder[ToolResult] = Decoder.instance { c =>
    for
      toolName <- c.downField("tool_name").as[String]
      arguments <- c.downField("arguments").as[Map[String, Json]]
      result <- c.downField("result").as[Json]
      error <- c.downField("error").as[Option[String]]
    yield ToolResult(toolName, arguments, result, error)
  }

case class Event(name: String, data: Map[String, Json] = Map.empty)

object Event:

  /** Sent by the runner to the evaluated agent when every participant is waiting. */
  val AllWaiting = "all_waiting"

  /** Used by the runner to forward observed conversation messages to observers. */
  val ConversationMessage = "conversation_message"

  /**
   * Event names the harness itself sends. Event sources may not emit them: the loader rejects them
   * in `emits`, and the runner drops them from emissions, so they can't be impersonated.
   */
  val ReservedNames: Set[String] = Set(AllWaiting, ConversationMessage)
  given Encoder[Event] = Encoder.instance { e =>
    Json.obj("name" -> e.name.asJson, "data" -> e.data.asJson)
  }
  given Decoder[Event] = Decoder.instance { c =>
    for
      name <- c.downField("name").as[String]
      data <- c.downField("data").as[Option[Map[String, Json]]]
    yield Event(name, data.getOrElse(Map.empty))
  }

case class ToolInteraction(call: ToolCall, result: ToolResult)

object ToolInteraction:
  given Encoder[ToolInteraction] = Encoder.instance { ti =>
    Json.obj("call" -> ti.call.asJson, "result" -> ti.result.asJson)
  }
  given Decoder[ToolInteraction] = Decoder.instance { c =>
    for
      call <- c.downField("call").as[ToolCall]
      result <- c.downField("result").as[ToolResult]
    yield ToolInteraction(call, result)
  }

/** An action taken by a participant (sent back to the scenario runner). */
enum Action:
  case Send(message: Message, toolInteractions: List[ToolInteraction] = Nil)
  case End

object Action:
  def send(
      sender: String,
      content: String,
      toolInteractions: List[ToolInteraction] = Nil,
      trace: Option[Json] = None
  ): Action =
    Action.Send(Message(sender, content, trace), toolInteractions)

  given Encoder[Action] = Encoder.instance {
    case Action.Send(message, toolInteractions) =>
      Json.obj(
        "type" -> "send".asJson,
        "message" -> message.asJson,
        "tool_interactions" -> toolInteractions.asJson
      )
    case Action.End =>
      Json.obj("type" -> "end".asJson)
  }
  given Decoder[Action] = Decoder.instance { c =>
    c.downField("type").as[String].flatMap {
      case "send" =>
        for
          message <- c.downField("message").as[Message]
          toolInteractions <- c.downField("tool_interactions").as[Option[List[ToolInteraction]]]
        yield Action.Send(message, toolInteractions.getOrElse(Nil))
      case "end" =>
        Right(Action.End)
      case other =>
        Left(DecodingFailure(s"Unknown action type: $other", c.history))
    }
  }
