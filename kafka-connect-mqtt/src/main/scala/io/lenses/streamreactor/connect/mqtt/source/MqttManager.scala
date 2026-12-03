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

import io.lenses.kcql.Kcql
import io.lenses.streamreactor.connect.converters.source.Converter
import io.lenses.streamreactor.connect.mqtt.config.MqttSourceSettings
import com.typesafe.scalalogging.StrictLogging
import org.apache.kafka.common.config.ConfigException
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.source.SourceRecord
import org.eclipse.paho.client.mqttv3._
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence

import java.util
import java.util.Base64
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.ListHasAsScala

class MqttManager private[source] (
  connectionFn:            MqttSourceSettings => MqttConnectOptions,
  convertersMap:           Map[String, Converter],
  settings:                MqttSourceSettings,
  clientFactory:           (String, String) => IMqttClient,
  initialReconnectDelayMs: Long = ManualAckSessionController.DefaultInitialReconnectDelayMs,
  subscribeTimeoutMs:      Long = MqttSubscriber.DefaultSubscribeTimeout,
) extends AutoCloseable
    with StrictLogging
    with MqttCallbackExtended {

  def this(
    connectionFn:  MqttSourceSettings => MqttConnectOptions,
    convertersMap: Map[String, Converter],
    settings:      MqttSourceSettings,
  ) = this(
    connectionFn,
    convertersMap,
    settings,
    (serverUri, clientId) => new MqttClient(serverUri, clientId, new MemoryPersistence()),
    ManualAckSessionController.DefaultInitialReconnectDelayMs,
    MqttSubscriber.DefaultSubscribeTimeout,
  )

  private val kcqlArray = settings.kcql.map(Kcql.parse)

  // These structures are used in callbacks of MqttClient, hence instantiation must precede MqttClient.
  private val queue             = new LinkedBlockingQueue[SourceRecord]()
  private val closing           = new AtomicBoolean(false)
  private val connectGeneration = new AtomicLong(0L)
  private val fatalError        = new AtomicReference[Throwable](null)
  private val stateLock         = new AnyRef
  private val sourceToTopicMap  = kcqlArray.map(c => c.getSource -> c).toMap
  require(kcqlArray.nonEmpty, s"Invalid $kcqlArray parameter. At least one statement needs to be provided")
  private val regexMap = kcqlArray.filter(_.getWithRegex != null).map(k => k -> k.getWithRegex.r).toMap
  private val options = {
    val opts = connectionFn(settings)
    if (settings.manualAcks) {
      // With manual ACKs enabled, reconnects are managed per connection using a fresh IMqttClient and
      // callback session so delayed callbacks from a dead connection can never enter a new session.
      opts.setAutomaticReconnect(false)
    }
    opts
  }
  private val subscriber = new MqttSubscriber(
    clientId           = settings.clientId,
    topics             = sourceToTopicMap.keySet.toArray,
    requestedQos       = settings.mqttQualityOfService,
    subscribeTimeoutMs = subscribeTimeoutMs,
    fatalError         = fatalError,
    requireQos1Grant   = settings.manualAcks,
  )

  // Assign legacyClient BEFORE registering callbacks and connecting so connectComplete() never sees an uninitialized field.
  private val legacyClient: Option[ManagedMqttClient] =
    if (settings.manualAcks) None else Some(new ManagedMqttClient(createMqttClient()))

  private val manualAckController: Option[ManualAckSessionController] =
    if (settings.manualAcks) {
      Some(
        new ManualAckSessionController(
          settings                = settings,
          options                 = options,
          createClient            = () => createMqttClient(),
          subscriber              = subscriber,
          queue                   = queue,
          fatalError              = fatalError,
          resolveConverter        = resolveMessageConverter,
          initialReconnectDelayMs = initialReconnectDelayMs,
        ),
      )
    } else {
      None
    }

  manualAckController match {
    case Some(controller) =>
      controller.start()
    case None =>
      val managed = legacyClient.get
      managed.client.setCallback(this)
      try {
        logger.info(s"Connecting to ${settings.connection}")
        managed.client.connect(options)
        logger.info(s"Connected to ${settings.connection} as ${settings.clientId}")
      } catch {
        case t: Throwable =>
          subscriber.shutdownNow()
          managed.closeBestEffort()
          throw t
      }
  }

  override def close(): Unit =
    manualAckController match {
      case Some(controller) =>
        controller.close()
      case None =>
        stateLock.synchronized {
          closing.set(true)
          connectGeneration.incrementAndGet()
        }
        subscriber.shutdownNow()
        legacyClient.foreach(_.closeStrict())
    }

  def acknowledge(record: SourceRecord): Unit =
    manualAckController.foreach(_.acknowledge(record))

  override def deliveryComplete(token: IMqttDeliveryToken): Unit = {}

  private def createMqttClient(): IMqttClient = {
    val servers = settings.connection.split(',').map(_.trim).filter(_.nonEmpty)
    clientFactory(servers.head, settings.clientId)
  }

  private def compareTopic(actualTopic: String, subscribedTopic: String): Boolean =
    actualTopic.matches(
      subscribedTopic.replaceAll("\\$share/.*?/", "")
        .replaceAll("\\+", "[^/]+")
        .replaceAll("#", ".*")
        .replace("$", ".+"),
    )

  private def checkTopic(topic: String, kcql: Kcql): Boolean =
    regexMap.get(kcql).map(r => r.pattern.matcher(topic).matches())
      .getOrElse(compareTopic(topic, kcql.getSource))

  private def resolveMessageConverter(topic: String): MqttMessage => Option[SourceRecord] = {
    val matched = sourceToTopicMap
      .filter(t => checkTopic(topic, t._2))
      .map(t => t._2.getSource)

    val wildcard = matched.headOption.getOrElse {
      throw new ConfigException(s"Topic '$topic' can not be matched with a source defined by KCQL.")
    }
    val kcql = sourceToTopicMap
      .getOrElse(
        wildcard,
        throw new ConfigException(
          s"Topic $topic is not configured. Available topics are:${sourceToTopicMap.keySet.mkString(",")}",
        ),
      )

    val kafkaTopic = MqttManager.replaceSlashes(kcql, topic)

    val converter = convertersMap.getOrElse(
      wildcard,
      throw new RuntimeException(s"$wildcard topic is missing the converter instance."),
    )

    // if we are dealing with avro we need the wildcard to lookup the avro schema
    val sourceTopic = if (settings.avro) wildcard else topic
    val keys = Option(kcql.getWithKeys).map { l =>
      val scalaList: Seq[String] = l.asScala.toSeq
      scalaList
    }.getOrElse(Seq.empty[String])

    (message: MqttMessage) =>
      Option(
        converter.convert(
          kafkaTopic,
          sourceTopic,
          message.getId.toString,
          message.getPayload,
          keys,
          kcql.getKeyDelimeter,
        ),
      )
  }

  override def messageArrived(topic: String, message: MqttMessage): Unit =
    manualAckController match {
      case Some(controller) =>
        controller.messageArrived(topic, message)
      case None =>
        if (settings.logMessageReceived) {
          val msg = new String(Base64.getEncoder.encode(message.getPayload))
          logger.debug(
            s"Message received on topic [$topic]. Message id =[${message.getId}] , isDuplicate=${message.isDuplicate}, payload=$msg",
          )
        }

        val convert = resolveMessageConverter(topic)

        if (!message.isDuplicate || (settings.processDuplicates && message.isDuplicate)) {
          try {
            convert(message) match {
              case Some(record) =>
                queue.add(record)
                message.setRetained(false)
              case None =>
                logger.warn(
                  s"Error converting message with id:${message.getId} on topic:$topic. 'null' record returned by converter",
                )
                if (settings.throwOnConversion)
                  throw new RuntimeException(
                    s"Error converting message with id:${message.getId} on topic:$topic. 'null' record returned by converter",
                  )
            }
          } catch {
            case e: Exception =>
              logger.error(s"Error handling message with id:${message.getId} on topic:$topic", e)
              if (settings.throwOnConversion) throw e
              else logger.warn(s"Error is handled. Message will be lost! Id = ${message.getId} on topic=$topic")
          }
        }
    }

  override def connectionLost(cause: Throwable): Unit =
    manualAckController match {
      case Some(controller) =>
        controller.connectionLost(cause)
      case None =>
        stateLock.synchronized {
          connectGeneration.incrementAndGet()
        }
        logger.warn("Connection lost. Re-connecting is set to true", cause)
    }

  private def checkFatalError(): Unit =
    Option(fatalError.get()).foreach { err =>
      throw new ConnectException("MQTT source manager encountered a fatal error", err)
    }

  def getRecords(target: util.Collection[SourceRecord]): Int = {
    checkFatalError()
    Option(queue.poll(settings.pollingTimeout.toLong, TimeUnit.MILLISECONDS)) match {
      case Some(x) =>
        target.add(x)
        queue.drainTo(target) + 1
      case None =>
        checkFatalError()
        0
    }
  }

  override def connectComplete(reconnect: Boolean, serverURI: String): Unit =
    manualAckController match {
      case Some(controller) =>
        controller.connectComplete(reconnect, serverURI)
      case None =>
        if (closing.get()) return
        val gen = connectGeneration.get()
        legacyClient.foreach { managed =>
          subscriber.submit(
            targetClient         = managed.client,
            isReconnect          = reconnect,
            allowTimeoutRecovery = false,
            stateLock            = stateLock,
            isStillCurrentLocked = () => !closing.get() && gen == connectGeneration.get(),
            onSubscribeSuccess   = () => (),
            onTransientFailure   = () => (),
          )
        }
    }
}

object MqttManager {
  def replaceSlashes(kcql: Kcql, topic: String): String = {
    val sanitizedTopic = topic.replaceFirst("^/", "").replaceAll("/+", "_").replaceAll("/", "_")
    kcql.getTarget match {
      case "$"                          => sanitizedTopic
      case other if other.contains("$") => other.replace("$", sanitizedTopic)
      case other                        => other
    }
  }
}
