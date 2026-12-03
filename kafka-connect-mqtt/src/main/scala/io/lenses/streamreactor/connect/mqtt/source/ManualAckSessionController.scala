/*
 * Copyright 2017-2026 Lenses.io Ltd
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
package io.lenses.streamreactor.connect.mqtt.source

import com.typesafe.scalalogging.StrictLogging
import io.lenses.streamreactor.connect.mqtt.config.MqttConfigConstants
import io.lenses.streamreactor.connect.mqtt.config.MqttSourceSettings
import org.apache.kafka.connect.source.SourceRecord
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.eclipse.paho.client.mqttv3.MqttMessage

import java.util
import java.util.Base64
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.ListHasAsScala

/**
 * Manages per-connection Paho client sessions when connect.mqtt.manual.acks=true.
 *
 * Each connection gets a fresh IMqttClient and dedicated ConnectionSession callback so
 * delayed callbacks from a dead connection can never enter or corrupt a replacement session.
 * Reconnects run with persistent exponential backoff that resets only after a successful SUBACK.
 */
private[source] final class ManualAckSessionController(
  settings:                MqttSourceSettings,
  options:                 MqttConnectOptions,
  createClient:            () => IMqttClient,
  subscriber:              MqttSubscriber,
  queue:                   LinkedBlockingQueue[SourceRecord],
  fatalError:              AtomicReference[Throwable],
  resolveConverter:        String => MqttMessage => Option[SourceRecord],
  initialReconnectDelayMs: Long = ManualAckSessionController.DefaultInitialReconnectDelayMs,
) extends AutoCloseable
    with StrictLogging {

  private val ackLock         = new AnyRef
  private val closing         = new AtomicBoolean(false)
  private val deliverySeq     = new AtomicLong(0L)
  private val retiringClients = new util.LinkedHashSet[ManagedMqttClient]()
  private var nextBackoffMs   = math.max(1L, initialReconnectDelayMs)
  private var currentSession: ConnectionSession = _

  private val reconnectExecutor: ExecutorService = Executors.newSingleThreadExecutor { runnable =>
    val thread = new Thread(runnable, s"mqtt-source-reconnect-${settings.clientId}")
    thread.setDaemon(true)
    thread
  }

  def start(): Unit = {
    val initialManaged = new ManagedMqttClient(createClient())
    val initialSession = new ConnectionSession(initialManaged, isReconnect = false)
    initialManaged.client.setManualAcks(true)
    initialManaged.client.setCallback(initialSession)
    ackLock.synchronized {
      currentSession = initialSession
    }
    try {
      logger.info(s"Connecting to ${settings.connection}")
      initialManaged.client.connect(options)
      logger.info(s"Connected to ${settings.connection} as ${settings.clientId}")
    } catch {
      case t: Throwable =>
        ackLock.synchronized {
          initialSession.deactivate()
          currentSession = null
        }
        subscriber.shutdownNow()
        reconnectExecutor.shutdownNow()
        initialManaged.closeBestEffort()
        throw t
    }
  }

  def acknowledge(record: SourceRecord): Unit =
    ackLock.synchronized {
      if (!closing.get() && currentSession != null) {
        currentSession.acknowledge(record)
      }
    }

  def messageArrived(topic: String, message: MqttMessage): Unit = {
    val session = ackLock.synchronized(currentSession)
    if (session != null) {
      session.messageArrived(topic, message)
    }
  }

  def connectionLost(cause: Throwable): Unit = {
    val session = ackLock.synchronized(currentSession)
    if (session != null) {
      session.connectionLost(cause)
    }
  }

  def connectComplete(reconnect: Boolean, serverURI: String): Unit = {
    val session = ackLock.synchronized(currentSession)
    if (session != null) {
      session.connectComplete(reconnect, serverURI)
    }
  }

  override def close(): Unit = {
    val (activeToClose, retiredToClose): (Option[ManagedMqttClient], Seq[ManagedMqttClient]) =
      ackLock.synchronized {
        closing.set(true)
        val prev = Option(currentSession)
        prev.foreach(_.deactivate())
        currentSession = null
        val retired = new util.ArrayList[ManagedMqttClient](retiringClients)
        retiringClients.clear()
        (prev.map(_.managedClient), retired.asScala.toSeq)
      }

    subscriber.shutdownNow()
    reconnectExecutor.shutdownNow()

    var terminalFailure: Option[MqttException] = None
    try {
      // Close the active client first so any in-progress connect() on reconnectExecutor unblocks immediately.
      activeToClose.foreach { mc =>
        try {
          mc.closeStrict()
        } catch {
          case e: MqttException =>
            terminalFailure = Some(e)
        }
      }
      retiredToClose.foreach(_.closeBestEffort())
    } finally {
      try {
        val _ = reconnectExecutor.awaitTermination(5, TimeUnit.SECONDS)
      } catch {
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
      }
      val leftover = ackLock.synchronized {
        val list = new util.ArrayList[ManagedMqttClient](retiringClients)
        retiringClients.clear()
        list.asScala.toSeq
      }
      leftover.foreach(_.closeBestEffort())
    }

    terminalFailure.foreach(throw _)
  }

  private def consumeReconnectBackoffMs(): Long =
    ackLock.synchronized {
      val delay = nextBackoffMs
      nextBackoffMs = math.min(delay * 2L, ManualAckSessionController.MaxReconnectBackoffMs)
      delay
    }

  private def deactivateAndScheduleReconnect(failedSession: ConnectionSession): Unit = {
    val (shouldReconnect, waitBeforeFirstAttempt) = ackLock.synchronized {
      val wasCurrent    = currentSession eq failedSession
      val wasSubscribed = failedSession.isSubscribed
      failedSession.deactivate()
      if (wasCurrent) {
        currentSession = null
        retiringClients.add(failedSession.managedClient)
      }
      (wasCurrent && !closing.get() && fatalError.get() == null, !wasSubscribed)
    }

    if (shouldReconnect) {
      try {
        val _ = reconnectExecutor.submit(
          new Runnable {
            override def run(): Unit = {
              ackLock.synchronized {
                retiringClients.remove(failedSession.managedClient)
              }
              failedSession.managedClient.closeBestEffort()
              reconnectLoop(waitBeforeFirstAttempt)
            }
          },
        )
      } catch {
        case _: RejectedExecutionException =>
          logger.debug("Skipping reconnect scheduling because MqttManager is closing")
      }
    }
  }

  private def sleepBackoff(delayMs: Long): Boolean =
    try {
      Thread.sleep(delayMs)
      true
    } catch {
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        false
    }

  private def reconnectLoop(waitBeforeFirstAttempt: Boolean): Unit = {
    var shouldWaitBeforeConnect = waitBeforeFirstAttempt
    var connected               = false
    while (!connected && !closing.get() && fatalError.get() == null) {
      if (shouldWaitBeforeConnect) {
        val delay = consumeReconnectBackoffMs()
        logger.warn(s"Waiting ${delay}ms before reconnect attempt")
        if (!sleepBackoff(delay)) {
          return
        }
      }
      shouldWaitBeforeConnect = true

      if (closing.get() || fatalError.get() != null) {
        return
      }

      val nextManaged = new ManagedMqttClient(createClient())
      val nextSession = new ConnectionSession(nextManaged, isReconnect = true)
      nextManaged.client.setManualAcks(true)
      nextManaged.client.setCallback(nextSession)

      val aborted = ackLock.synchronized {
        if (closing.get() || fatalError.get() != null) {
          nextSession.deactivate()
          true
        } else {
          currentSession = nextSession
          false
        }
      }

      if (aborted) {
        nextManaged.closeBestEffort()
        return
      }

      try {
        logger.info(s"Reconnecting to ${settings.connection} as ${settings.clientId}")
        nextManaged.client.connect(options)
        val closedDuringConnect = ackLock.synchronized {
          closing.get() || !nextSession.isActive || !(currentSession eq nextSession)
        }
        if (closedDuringConnect) {
          nextManaged.closeBestEffort()
          return
        }
        logger.info(s"Reconnected to ${settings.connection} as ${settings.clientId}")
        connected = true
      } catch {
        case e: Exception =>
          ackLock.synchronized {
            nextSession.deactivate()
            if (currentSession eq nextSession) {
              currentSession = null
            }
          }
          nextManaged.closeBestEffort()
          if (!closing.get() && fatalError.get() == null) {
            logger.warn("Reconnect attempt failed", e)
          }
      }
    }
  }

  private[source] final class ConnectionSession(
    val managedClient: ManagedMqttClient,
    isReconnect:       Boolean,
  ) extends MqttCallbackExtended {
    val client: IMqttClient = managedClient.client

    private var active     = true
    private var subscribed = false
    private val tracker    = new ManualAckTracker()

    def isActive:     Boolean = active
    def isSubscribed: Boolean = subscribed

    def markSubscribed(): Unit =
      subscribed = true

    def deactivate(): Unit = {
      active = false
      tracker.clear()
    }

    def acknowledge(record: SourceRecord): Unit =
      if (active) {
        tracker.acknowledge(record, emitAck)
      }

    private def emitAck(messageId: Int, qos: Int): Boolean =
      if (!closing.get() && active && client.isConnected) {
        try {
          client.messageArrivedComplete(messageId, qos)
          true
        } catch {
          case e: MqttException =>
            logger.warn(
              s"Failed to acknowledge MQTT message id=$messageId with QoS=$qos; broker may redeliver it",
              e,
            )
            false
        }
      } else {
        false
      }

    private def completeWithoutRecord(packetId: Int, qos: Int, isDup: Boolean): Unit =
      if (qos > 0) {
        ackLock.synchronized {
          if (!closing.get() && active && (currentSession eq this)) {
            tracker.completeWithoutRecord(packetId, qos, isDup, emitAck)
          }
        }
      }

    override def messageArrived(topic: String, message: MqttMessage): Unit = {
      val packetId = message.getId
      val qos      = message.getQos
      val isDup    = message.isDuplicate

      val admission = ackLock.synchronized {
        if (closing.get() || !active || !(currentSession eq this)) {
          ManualAckTracker.AdmissionAction.Ignore
        } else {
          tracker.admit(packetId, qos, isDup, topic)
        }
      }

      admission match {
        case ManualAckTracker.AdmissionAction.Ignore => return
        case ManualAckTracker.AdmissionAction.RecoverSession =>
          deactivateAndScheduleReconnect(this)
          return
        case ManualAckTracker.AdmissionAction.Process =>
      }

      if (settings.logMessageReceived) {
        val msg = new String(Base64.getEncoder.encode(message.getPayload))
        logger.debug(
          s"Message received on topic [$topic]. Message id =[$packetId] , isDuplicate=$isDup, payload=$msg",
        )
      }

      val convert = resolveConverter(topic)

      if (!isDup || settings.processDuplicates) {
        try {
          convert(message) match {
            case Some(rawRecord) =>
              val record =
                if (qos > 0) ManualAckTracker.wrapDeliveryRecord(rawRecord, deliverySeq)
                else rawRecord
              val needsRecovery = ackLock.synchronized {
                if (closing.get() || !active || !(currentSession eq this)) {
                  false
                } else if (qos > 0) {
                  if (!tracker.registerDelivery(packetId, qos, isDup, record)) {
                    true
                  } else {
                    queue.add(record)
                    message.setRetained(false)
                    false
                  }
                } else {
                  queue.add(record)
                  message.setRetained(false)
                  false
                }
              }
              if (needsRecovery) {
                deactivateAndScheduleReconnect(this)
              }
            case None =>
              logger.warn(
                s"Error converting message with id:$packetId on topic:$topic. 'null' record returned by converter",
              )
              if (settings.throwOnConversion)
                throw new RuntimeException(
                  s"Error converting message with id:$packetId on topic:$topic. 'null' record returned by converter",
                )
              else
                completeWithoutRecord(packetId, qos, isDup)
          }
        } catch {
          case e: Exception =>
            logger.error(s"Error handling message with id:$packetId on topic:$topic", e)
            if (settings.throwOnConversion) throw e
            else {
              logger.warn(s"Error is handled. Message will be lost! Id = $packetId on topic=$topic")
              completeWithoutRecord(packetId, qos, isDup)
            }
        }
      } else {
        logger.debug(
          s"Skipping duplicate message id=$packetId on topic=$topic because ${MqttConfigConstants.PROCESS_DUPES_CONFIG} is false",
        )
        completeWithoutRecord(packetId, qos, isDup)
      }
    }

    override def connectionLost(cause: Throwable): Unit = {
      logger.warn("Connection lost. Scheduling reconnect with a fresh MQTT client session", cause)
      deactivateAndScheduleReconnect(this)
    }

    override def deliveryComplete(token: IMqttDeliveryToken): Unit = {}

    override def connectComplete(reconnect: Boolean, serverURI: String): Unit = {
      val stillCurrent = ackLock.synchronized(!closing.get() && active && (currentSession eq this))
      if (!stillCurrent) return
      subscriber.submit(
        targetClient         = client,
        isReconnect          = isReconnect || reconnect,
        allowTimeoutRecovery = true,
        stateLock            = ackLock,
        isStillCurrentLocked = () => !closing.get() && active && (currentSession eq this),
        onSubscribeSuccess = () => {
          markSubscribed()
          nextBackoffMs = math.max(1L, initialReconnectDelayMs)
        },
        onTransientFailure = () => deactivateAndScheduleReconnect(this),
      )
    }
  }
}

private[source] object ManualAckSessionController {
  val DefaultInitialReconnectDelayMs: Long = 1000L
  val MaxReconnectBackoffMs:          Long = 30000L
}
