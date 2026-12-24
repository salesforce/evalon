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

import org.scalatest.funsuite.AnyFunSuite

import com.salesforce.spearhead.evalon.model.Event

class EventSourceActorTest extends AnyFunSuite:

  private val source = "case_events"

  test("empty array is a successful decision to emit nothing") {
    assert(EventSourceActor.decodeEmissions(source, "[]") == Nil)
    assert(EventSourceActor.decodeEmissions(source, "  []  ") == Nil)
  }

  test("valid nonempty array emits events in order") {
    val events = EventSourceActor.decodeEmissions(
      source,
      """[{"name":"refund_requested","data":{"id":"1"}},{"name":"refund_approved","data":{}}]"""
    )
    assert(
      events == List(
        Event("refund_requested", Map("id" -> io.circe.Json.fromString("1"))),
        Event("refund_approved", Map.empty)
      )
    )
  }

  test("blank reply fails with source name and reason") {
    val ex = intercept[IllegalArgumentException] {
      EventSourceActor.decodeEmissions(source, "")
    }
    assert(ex.getMessage.contains("case_events"))
    assert(ex.getMessage.contains("blank"))
  }

  test("malformed JSON fails with source name and reason") {
    val ex = intercept[IllegalArgumentException] {
      EventSourceActor.decodeEmissions(source, "not json")
    }
    assert(ex.getMessage.contains("case_events"))
    assert(ex.getMessage.toLowerCase.contains("json"))
  }

  test("top-level object fails with source name and reason") {
    val ex = intercept[IllegalArgumentException] {
      EventSourceActor.decodeEmissions(
        source,
        """{"events":[{"name":"refund_approved","data":{}}]}"""
      )
    }
    assert(ex.getMessage.contains("case_events"))
    assert(ex.getMessage.toLowerCase.contains("array"))
  }

  test("invalid entry reports array index and missing data field") {
    val ex = intercept[IllegalArgumentException] {
      EventSourceActor.decodeEmissions(
        source,
        """[{"name":"refund_requested","data":{}},{"name":"refund_approved"}]"""
      )
    }
    assert(ex.getMessage.contains("case_events"))
    assert(ex.getMessage.contains("1"))
    assert(ex.getMessage.contains("data"))
  }

  test("invalid entry reports array index and missing name field") {
    val ex = intercept[IllegalArgumentException] {
      EventSourceActor.decodeEmissions(source, """[{"data":{}}]""")
    }
    assert(ex.getMessage.contains("case_events"))
    assert(ex.getMessage.contains("0"))
    assert(ex.getMessage.contains("name"))
  }
