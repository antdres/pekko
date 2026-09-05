/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.pekko.remote

import org.apache.pekko
import pekko.actor.ActorIdentity
import pekko.actor.ActorPath
import pekko.actor.ActorRef
import pekko.actor.ActorSystem
import pekko.actor.Identify
import pekko.actor.Props
import pekko.event.LogMarker
import pekko.event.Logging.Info
import pekko.event.Logging.LogEvent
import pekko.event.Logging.LogEventWithMarker
import pekko.event.Logging.Warning
import pekko.remote.artery.ArteryMultiNodeSpec
import pekko.remote.artery.RemoteDeploymentSpec
import pekko.testkit.EventFilter
import pekko.testkit.ImplicitSender
import pekko.testkit.TestProbe

import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

object InboundRemoteDeploymentSpec {

  val actorName = "deployed"

  private val deployedClassName = classOf[RemoteDeploymentSpec.Echo1].getCanonicalName

  def config(useUnsafe: Boolean, allowListEnabled: Boolean): Config =
    ConfigFactory.parseString(s"""
      pekko.loglevel = INFO
      pekko.log-dead-letters-during-shutdown = off
      pekko.remote.use-unsafe-remote-features-outside-cluster = $useUnsafe
      pekko.remote.deployment.enable-allow-list = $allowListEnabled
      pekko.remote.deployment.allowed-actor-classes = ["$deployedClassName"]
      """)
}

/**
 * Remote deployment is requested by a peer with a `DaemonMsgCreate` to the `/remote` daemon, which lets that peer
 * pick the actor class, its constructor arguments and its supervisor. These specs verify that such a request is
 * only accepted when remote deployment is enabled on the receiving node, i.e. when Cluster is used or
 * `pekko.remote.use-unsafe-remote-features-outside-cluster` is `on` there.
 *
 * `system` is the node that is deployed onto and carries the setting under test.
 */
abstract class InboundRemoteDeploymentSpec(useUnsafe: Boolean, allowListEnabled: Boolean = false)
    extends ArteryMultiNodeSpec(InboundRemoteDeploymentSpec.config(useUnsafe, allowListEnabled))
    with ImplicitSender {

  import InboundRemoteDeploymentSpec._

  protected val provider: RemoteActorRefProvider = RARP(system).provider

  // the deploying node always has remote deployment enabled, whether this node accepts what it sends is
  // what is under test
  protected val deployerSystem: ActorSystem = newRemoteSystem(
    name = Some(s"Deployer${system.name}"),
    extraConfig = Some(s"""
      pekko.remote.use-unsafe-remote-features-outside-cluster = on
      pekko.actor.deployment {
        /$actorName.remote = "pekko://${system.name}@localhost:$localPort"
      }
      """))

  /** Has `deployerSystem` deploy an actor onto this node, as its deployment configuration says. */
  protected def deployOntoThisNode(): ActorRef = {
    val deployed = deployerSystem.actorOf(Props[RemoteDeploymentSpec.Echo1](), actorName)
    deployed.path.address shouldEqual address(system)
    deployed
  }

  protected def expectNoActorAt(path: ActorPath): Unit = {
    system.actorSelection(path) ! Identify(actorName)
    expectMsg(ActorIdentity(actorName, None))
  }

  /**
   * `EventFilter.warning`/`EventFilter.info` only match the message text, so match on the event itself to also
   * assert the `LogMarker.Security` that operators filter security events on.
   */
  protected def securityLog(level: Class[?], snippet: String): PartialFunction[LogEvent, Boolean] = {
    case event: LogEventWithMarker if level.isInstance(event) =>
      event.marker == LogMarker.Security && event.message.toString.contains(snippet)
  }
}

class InboundRemoteDeploymentDisabledSpec extends InboundRemoteDeploymentSpec(useUnsafe = false) {

  "Inbound remote deployment on a node without Cluster" must {

    "be disabled with the default settings" in {
      system.settings.HasCluster shouldBe false
      provider.remoteSettings.UseUnsafeRemoteFeaturesWithoutCluster shouldBe false
      provider.hasClusterOrUseUnsafe shouldBe false
    }

    "not create the requested actor, and log a security marked warning" in {
      val deployed = EventFilter
        .custom(securityLog(classOf[Warning], "remote deployment is disabled"), occurrences = 1)
        .intercept {
          deployOntoThisNode()
        }

      expectNoActorAt(deployed.path)
    }
  }
}

class InboundRemoteDeploymentAllowListSpec
    extends InboundRemoteDeploymentSpec(useUnsafe = false, allowListEnabled = true) {

  "Inbound remote deployment on a node without Cluster, with an allow list" must {

    "not create an allow listed actor, since the allow list does not enable remote deployment" in {
      val deployed = EventFilter
        .custom(securityLog(classOf[Warning], "remote deployment is disabled"), occurrences = 1)
        .intercept {
          deployOntoThisNode()
        }

      expectNoActorAt(deployed.path)
    }
  }
}

class InboundRemoteDeploymentEnabledSpec extends InboundRemoteDeploymentSpec(useUnsafe = true) {

  "Inbound remote deployment on a node with 'use-unsafe-remote-features-outside-cluster = on'" must {

    "be enabled" in {
      system.settings.HasCluster shouldBe false
      provider.hasClusterOrUseUnsafe shouldBe true
    }

    "create the requested actor, and log it with a security marker" in {
      val deployed = EventFilter
        .custom(securityLog(classOf[Info], "Created remote deployed Actor of class"), occurrences = 1)
        .intercept {
          deployOntoThisNode()
        }

      val probe = TestProbe()(deployerSystem)
      deployed.tell("ping", probe.ref)
      probe.expectMsg("ping")
    }
  }
}
