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

import scala.concurrent.{ExecutionContext, Future}

import io.circe.parser.*
import io.circe.syntax.*
import sttp.client4.*

import com.salesforce.spearhead.evalon.model.{Action, ParticipantConfig, Text}

/**
 * Proxies the Agent trait over HTTP to a remote implementation in any language.
 *
 * Stateless: every `step` call serializes the full history + events + target conversation and POSTs
 * to the configured endpoint. No internal buffers. The remote server runs its own tools and returns
 * the resulting action plus the tool trace. `prompt` is the evaluated participant's prompt fields,
 * sent with every step; what to do with them is the server's choice.
 */
class RemoteAgent(
    endpoint: String,
    backend: Backend[Future],
    prompt: RemoteAgent.Prompt = RemoteAgent.Prompt()
)(using ec: ExecutionContext)
    extends Agent:

  private val retryableStatusCodes = Set(429, 502, 503, 529)
  private val maxRetries = 3
  private val baseDelayMs = 1000

  override def step(request: AgentStep): Future[Action] =
    val body = StepRequest(
      protocolVersion = StepRequest.currentVersion,
      history = request.history,
      events = request.events,
      respondIn = request.respondIn,
      addressed = request.addressed,
      name = request.name,
      prompt = prompt
    )
    sendWithRetry(body.asJson.noSpaces)

  private def sendWithRetry(
      requestBody: String,
      attempt: Int = 0
  ): Future[Action] =
    basicRequest
      .post(uri"$endpoint/v1/step")
      .header("content-type", "application/json")
      .body(requestBody)
      .response(asString)
      .send(backend)
      .flatMap { response =>
        response.body match
          case Right(body) =>
            parse(body).flatMap(_.as[StepResponse]) match
              case Right(StepResponse(action)) => Future.successful(action)
              case Left(err) =>
                Future.failed(
                  RuntimeException(s"Failed to parse remote agent response: $err\nBody: $body")
                )
          case Left(errorBody)
              if retryableStatusCodes.contains(response.code.code) && attempt < maxRetries =>
            val delay = baseDelayMs * (1 << attempt)
            Future {
              Thread.sleep(delay)
            }.flatMap(_ => sendWithRetry(requestBody, attempt + 1))
          case Left(errorBody) =>
            Future.failed(
              RuntimeException(s"Remote agent error (${response.code}): $errorBody")
            )
      }

object RemoteAgent:

  /**
   * The evaluated participant's prompt fields. A blank field is sent as unset, and a set one is
   * trimmed, however the Prompt was built.
   */
  final case class Prompt(
      template: Option[String] = None,
      persona: Option[String] = None,
      goal: Option[String] = None
  )

  object Prompt:
    def of(config: ParticipantConfig): Prompt =
      Prompt(
        template = Text.present(config.template),
        persona = Text.present(Some(config.persona)),
        goal = Text.present(Some(config.goal))
      )
