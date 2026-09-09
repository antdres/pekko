/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file is part of the Apache Pekko project, which was derived from Akka.
 */

/*
 * Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
 */

package org.apache.pekko.persistence.query.internal

import java.io.NotSerializableException
import java.time.Instant
import java.util.UUID

import scala.annotation.tailrec

import org.apache.pekko
import pekko.persistence.query.NoOffset
import pekko.persistence.query.Sequence
import pekko.persistence.query.TimeBasedUUID
import pekko.persistence.query.TimestampOffset
import pekko.persistence.query.internal.protobuf.QueryMessages
import pekko.persistence.query.typed.EventEnvelope
import pekko.protobufv3.internal.ByteString
import pekko.remote.ContainerFormats
import pekko.serialization.SerializationExtension
import pekko.serialization.SerializerWithStringManifest
import pekko.testkit.PekkoSpec

class QuerySerializerSpec extends PekkoSpec {

  private val serialization = SerializationExtension(system)

  def verifySerialization(obj: AnyRef): Unit = {
    val serializer = serialization.findSerializerFor(obj).asInstanceOf[SerializerWithStringManifest]
    val manifest = serializer.manifest(obj)
    val bytes = serialization.serialize(obj).get
    val deserialized = serialization.deserialize(bytes, serializer.identifier, manifest).get
    deserialized shouldBe obj
  }

  private val envelopeSerializerId =
    serialization
      .findSerializerFor(EventEnvelope(NoOffset, "TestEntity|id1", 1L, "event1", 0L, "TestEntity", 0))
      .identifier

  /**
   * Builds the bytes of an `EventEnvelope` whose event is an `EventEnvelope` whose event is an
   * `EventEnvelope` and so on, `depth` times. Such a message is accepted by the wire format even
   * though it can't be produced by `toBinary`, because the event is an opaque `Payload` that is
   * only parsed when the enclosing envelope is deserialized.
   */
  private def nestedEventEnvelopeBytes(depth: Int): Array[Byte] = {
    def envelopeBytes(event: Option[ContainerFormats.Payload]): Array[Byte] = {
      val builder = QueryMessages.EventEnvelope
        .newBuilder()
        .setPersistenceId("TestEntity|id1")
        .setEntityType("TestEntity")
        .setSlice(0)
        .setSequenceNr(1L)
        .setTimestamp(0L)
        .setOffset("")
        .setOffsetManifest("NO")
      event.foreach(payload => builder.setEvent(payload))
      builder.build().toByteArray
    }

    @tailrec def nest(remaining: Int, inner: Array[Byte]): Array[Byte] =
      if (remaining == 0) inner
      else {
        val payload = ContainerFormats.Payload
          .newBuilder()
          .setEnclosedMessage(ByteString.copyFrom(inner))
          .setSerializerId(envelopeSerializerId)
          .setMessageManifest(ByteString.copyFromUtf8("a"))
          .build()
        nest(remaining - 1, envelopeBytes(Some(payload)))
      }

    nest(depth, envelopeBytes(None))
  }

  @tailrec private def nestingDepthOf(envelope: EventEnvelope[?], acc: Int = 0): Int =
    envelope.eventOption match {
      case Some(inner: EventEnvelope[?]) => nestingDepthOf(inner, acc + 1)
      case _                             => acc
    }

  "Query serializer" should {
    "serialize EventEnvelope with Sequence Offset" in {
      verifySerialization(
        EventEnvelope(Sequence(1L), "TestEntity|id1", 3L, "event1", System.currentTimeMillis(), "TestEntity", 5))
    }

    "serialize EventEnvelope with Meta" in {
      verifySerialization(
        new EventEnvelope(
          Sequence(1L),
          "TestEntity|id1",
          3L,
          Some("event1"),
          System.currentTimeMillis(),
          Some("some-meta"),
          "TestEntity",
          5))
    }

    "serialize EventEnvelope with Timestamp Offset" in {
      verifySerialization(
        EventEnvelope(
          TimestampOffset(Instant.now(), Instant.now(), Map("pid1" -> 3)),
          "TestEntity|id1",
          3L,
          "event1",
          System.currentTimeMillis(),
          "TestEntity",
          5))
    }

    "serialize EventEnvelope with TimeBasedUUID Offset" in {
      // 2019-12-16T15:32:36.148Z[UTC]
      val uuidString = "49225740-2019-11ea-a752-ffae2393b6e4"
      val timeUuidOffset = TimeBasedUUID(UUID.fromString(uuidString))
      verifySerialization(
        EventEnvelope(timeUuidOffset, "TestEntity|id1", 3L, "event1", System.currentTimeMillis(), "TestEntity", 5))
    }

    "serialize EventEnvelope with filtered and source" in {
      verifySerialization(
        EventEnvelope(
          Sequence(1L),
          "TestEntity|id1",
          3L,
          "event1",
          System.currentTimeMillis(),
          "TestEntity",
          5,
          filtered = true,
          source = "backtracking"))
    }

    "serialize EventEnvelope with source and tags" in {
      verifySerialization(
        new EventEnvelope(
          Sequence(1L),
          "TestEntity|id1",
          3L,
          Some("event1"),
          System.currentTimeMillis(),
          None,
          "TestEntity",
          5,
          filtered = false,
          source = "query",
          tags = Set("tag1", "tag2")))
    }

    "serialize Sequence Offset" in {
      verifySerialization(Sequence(0))
    }

    "serialize Timestamp Offset" in {
      verifySerialization(TimestampOffset(Instant.now(), Instant.now(), Map("pid1" -> 3)))
      verifySerialization(TimestampOffset(Instant.now(), Instant.now(), Map("pid1" -> 3, "pid2" -> 4)))
      verifySerialization(TimestampOffset(Instant.now(), Instant.now(), Map.empty))
      verifySerialization(TimestampOffset(Instant.now(), Map.empty))
    }

    "serialize TimeBasedUUID Offset" in {
      // 2019-12-16T15:32:36.148Z[UTC]
      val uuidString = "49225740-2019-11ea-a752-ffae2393b6e4"
      val timeUuidOffset = TimeBasedUUID(UUID.fromString(uuidString))
      verifySerialization(timeUuidOffset)
    }

    "serialize NoOffset" in {
      verifySerialization(NoOffset)
    }

    "deserialize nested EventEnvelope within the maximum nested deserialization depth" in {
      val bytes = nestedEventEnvelopeBytes(3)
      serialization.deserialize(bytes, envelopeSerializerId, "a").get match {
        case envelope: EventEnvelope[?] => nestingDepthOf(envelope) should ===(3)
      }
    }

    "not deserialize EventEnvelope nested deeper than the maximum nested deserialization depth" in {
      val bytes = nestedEventEnvelopeBytes(serialization.maxNestedDeserializationDepth * 2)
      val exception = intercept[NotSerializableException] {
        serialization.deserialize(bytes, envelopeSerializerId, "a").get
      }
      exception.getMessage should include("maximum nested deserialization depth")
    }
  }

}
