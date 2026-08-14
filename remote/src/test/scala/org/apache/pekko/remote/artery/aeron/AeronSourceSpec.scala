/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * license agreements; and to You under the Apache License, version 2.0:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * This file is part of the Apache Pekko project, which was derived from Akka.
 */

/*
 * Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
 */

package org.apache.pekko.remote.artery
package aeron

import java.io.File
import java.nio.ByteBuffer

import scala.concurrent.duration._

import io.aeron.Aeron
import io.aeron.driver.MediaDriver
import org.agrona.IoUtil

import org.apache.pekko
import pekko.actor.ExtendedActorSystem
import pekko.stream.scaladsl.Source
import pekko.testkit.PekkoSpec
import pekko.testkit.SocketUtil
import pekko.testkit.TestProbe

class AeronSourceSpec extends PekkoSpec("""
    pekko.stream.materializer.debug.fuzzing-mode = on
  """) {

  val driver = MediaDriver.launchEmbedded()

  val aeron = {
    val ctx = new Aeron.Context
    ctx.aeronDirectoryName(driver.aeronDirectoryName)
    Aeron.connect(ctx)
  }

  val idleCpuLevel = 5
  val taskRunner = {
    val r = new TaskRunner(system.asInstanceOf[ExtendedActorSystem], idleCpuLevel)
    r.start()
    r
  }

  override def afterTermination(): Unit = {
    taskRunner.stop()
    aeron.close()
    driver.close()
    IoUtil.delete(new File(driver.aeronDirectoryName), true)
    super.afterTermination()
  }

  private def rawEnvelopeOfSize(size: Int): EnvelopeBuffer = {
    val envelope = new EnvelopeBuffer(ByteBuffer.allocateDirect(size))
    envelope.byteBuffer.put(new Array[Byte](size))
    envelope.byteBuffer.flip()
    envelope
  }

  "AeronSource" must {

    "discard a fragmented message larger than the configured maximum payload, and still receive a later well-formed message" in {
      val port = SocketUtil.temporaryLocalPort(udp = true)
      val channel = s"aeron:udp?endpoint=localhost:$port"
      val streamId = 1

      // large enough that AeronSink can offer arbitrarily sized messages without hitting its own bound
      val sinkPool = new EnvelopeBufferPool(1024 * 1024, 8)
      // the bound that AeronSource must enforce on inbound reassembly
      val sourceMaxPayload = 4096
      val sourcePool = new EnvelopeBufferPool(sourceMaxPayload, 8)

      val probe = TestProbe()
      Source
        .fromGraph(new AeronSource(channel, streamId, aeron, taskRunner, sourcePool, NoOpRemotingFlightRecorder, 0))
        .runForeach(envelope => probe.ref ! envelope.byteBuffer.remaining)

      val oversizedSize = sourceMaxPayload * 4
      val normalSize = 100

      // a single fragmented message that on the wire exceeds the configured maximum payload must never
      // be delivered downstream, but a subsequent well-formed message on the same session must still
      // get through afterwards
      Source(List(rawEnvelopeOfSize(oversizedSize), rawEnvelopeOfSize(normalSize)))
        .runWith(new AeronSink(channel, streamId, aeron, taskRunner, sinkPool, 5.seconds, NoOpRemotingFlightRecorder))

      probe.expectMsg(15.seconds, normalSize)
      probe.expectNoMessage(500.millis)
    }

  }

}
