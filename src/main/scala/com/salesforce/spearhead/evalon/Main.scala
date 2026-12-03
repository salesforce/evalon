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

import java.net.http.HttpClient
import java.nio.file.{Path, Paths}

import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext}

import com.salesforce.spearhead.evalon.agent.{Agent, ClaudeAgent, RemoteAgent}
import com.salesforce.spearhead.evalon.llm.AnthropicClient
import com.salesforce.spearhead.evalon.model.{ParticipantConfig, ParticipantType, Scenario, Text}
import com.salesforce.spearhead.evalon.output.{DatasetWriter, TranscriptPrinter}
import com.salesforce.spearhead.evalon.scenario.ScenarioLoader
import com.salesforce.spearhead.evalon.tool.ToolRegistry

object Main:

  /** The built-in agent's system prompt when the evaluated participant sets no `template`. */
  val DefaultAgentSystemPrompt: String =
    """You are a helpful customer support agent. You assist customers by looking up information, taking actions on their behalf, and communicating clearly and empathetically.

Use the available tools to help resolve the customer's issue. Always confirm important actions with the customer before and after performing them."""

  /**
   * The built-in agent's system prompt: the evaluated participant's `template`, which replaces
   * everything, as it does for a simulated participant. Otherwise the default, followed by the
   * participant's `persona` and `goal` when they are set. Remote agents and `EvalonRunner` callers
   * bring their own agent, so this applies only here.
   */
  def agentSystemPrompt(scenario: Scenario): String =
    ScenarioLoader
      .evaluated(scenario)
      .toOption
      .map(agent => scenario.participants(agent.name)) match
      case None => DefaultAgentSystemPrompt
      case Some(config) =>
        Text.present(config.template).getOrElse {
          val lines = List(
            Text.present(Some(config.persona)).map(p => s"Your persona: $p"),
            Text.present(Some(config.goal)).map(g => s"Your goal: $g")
          ).flatten
          (DefaultAgentSystemPrompt :: lines).mkString("\n\n")
        }

  private def evaluatedConfig(scenario: Scenario): Option[ParticipantConfig] =
    scenario.participants.values.find(_.participantType == ParticipantType.Evaluated)

  /** The evaluated participant's `endpoint`, if it has one; then a remote agent is evaluated. */
  def remoteEndpoint(scenario: Scenario): Option[String] =
    evaluatedConfig(scenario).flatMap(p => Text.present(p.endpoint))

  /** What a remote agent is told about the participant it plays. */
  def remotePrompt(scenario: Scenario): RemoteAgent.Prompt =
    evaluatedConfig(scenario).fold(RemoteAgent.Prompt())(RemoteAgent.Prompt.of)

  def main(args: Array[String]): Unit =
    val scenarioPath =
      args.headOption.map(Path.of(_)).getOrElse(Path.of("scenarios/reschedule_flight.yaml"))

    val scenario = ScenarioLoader.load(scenarioPath) match
      case Right(s) => s
      case Left(e) => throw RuntimeException(s"Failed to load scenario: $e")

    println(s"Running scenario: ${scenario.name}")
    println(s"Conversations: ${scenario.conversations.map(_.name)}")
    println(s"Criteria: ${scenario.evalCriteria.size}")
    println()

    given ExecutionContext = ExecutionContext.global

    val client = AnthropicClient.create()
    val tools = ToolRegistry.build(scenario.context)

    val agent: Agent = remoteEndpoint(scenario) match
      case Some(url) =>
        // Force HTTP/1.1 to avoid upgrade requests that uvicorn rejects
        val httpClient = HttpClient
          .newBuilder()
          .version(HttpClient.Version.HTTP_1_1)
          .build()
        val backend = sttp.client4.httpclient.HttpClientFutureBackend.usingClient(httpClient)
        println(s"Using remote agent at $url")
        RemoteAgent(url, backend, remotePrompt(scenario))
      case None =>
        ClaudeAgent(tools, client, systemPrompt = agentSystemPrompt(scenario))

    val showConv = scenario.conversations.size > 1
    val printer = TranscriptPrinter(showConversation = showConv)
    val options = EvalonRunOptions().withOnEntryFn(printer.apply)

    println("=== Transcript ===\n")
    val system = EvalonRunner.newSystem()
    // Exit code tells callers/CI the outcome: 0 ok, 1 the agent under test failed, 2 the harness
    // failed (retryable). `finally` runs for cleanup only; the try/catch yields the code.
    val exitCode =
      try
        val result = EvalonRunner(system).run(scenario, agent, client, options)
        println(s"\nSimulation stopped: ${result.getStopReason}")
        TranscriptPrinter.printEval(result.scalaEvalResult)

        val outputDir = Paths.get("target", "evalon-runs")
        val savedPath = DatasetWriter.saveDatasetEntry(
          scenario,
          result.scalaTranscript,
          result.scalaEvalResult,
          outputDir
        )
        println(s"\n✓ Transcript saved to: $savedPath")
        0
      catch
        // The run failed fast rather than being silently judged. The transcript above was printed
        // live as it built, so it already shows progress up to the failure; just report the cause.
        case e: AgentStepFailedException =>
          Console.err.println(s"\n✗ Evaluated agent failed: ${e.getCause}")
          1
        case e: SimulationFailedException =>
          Console.err.println(
            s"\n✗ Simulation harness failed at participant '${e.getParticipant}': ${e.getCause}"
          )
          Console.err.println(
            "  This is a harness failure, not the agent under test; retry the run."
          )
          2
      finally
        system.terminate()
        Await.ready(system.whenTerminated, 30.seconds)

    if exitCode != 0 then System.exit(exitCode)
