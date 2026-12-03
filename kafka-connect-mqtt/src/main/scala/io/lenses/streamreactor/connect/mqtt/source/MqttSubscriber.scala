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
import org.apache.kafka.connect.errors.ConnectException
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttException

import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.atomic.AtomicReference

/**
 * Runs MQTT subscriptions off Paho's callback thread to avoid deadlocking its 10-slot
 * callback queue when a persistent session replays queued messages ahead of SUBACK,
 * bounds the SUBACK wait time, and validates returned SUBACK grant codes.
 */
private[source] final class MqttSubscriber(
  clientId:           String,
  topics:             Array[String],
  requestedQos:       Int,
  subscribeTimeoutMs: Long,
  fatalError:         AtomicReference[Throwable],
  requireQos1Grant:   Boolean = false,
) extends StrictLogging {

  private val subscribeExecutor: ExecutorService = Executors.newSingleThreadExecutor { runnable =>
    val thread = new Thread(runnable, s"mqtt-source-subscribe-$clientId")
    thread.setDaemon(true)
    thread
  }

  def shutdownNow(): Unit = {
    val _ = subscribeExecutor.shutdownNow()
  }

  def submit(
    targetClient:         IMqttClient,
    isReconnect:          Boolean,
    allowTimeoutRecovery: Boolean,
    stateLock:            AnyRef,
    isStillCurrentLocked: () => Boolean,
    onSubscribeSuccess:   () => Unit,
    onTransientFailure:   () => Unit,
  ): Unit = {
    val qos = Array.fill(topics.length)(requestedQos)

    try {
      val _ = subscribeExecutor.submit(
        new Runnable {
          override def run(): Unit =
            if (stateLock.synchronized(isStillCurrentLocked())) {
              try {
                if (isReconnect)
                  logger.warn(s"Reconnected. Resubscribing to topics [${topics.mkString(",")}]...")
                armSubscribeTimeout(targetClient)
                targetClient.subscribe(topics, qos)
                validateSubscriptionGrants(topics, qos)
                stateLock.synchronized {
                  if (isStillCurrentLocked()) {
                    onSubscribeSuccess()
                  }
                }
                if (isReconnect)
                  logger.warn(s"Resubscribed to topics [${topics.mkString(",")}] with QoS [${qos.mkString(",")}]")
                else
                  logger.info(s"Subscribed to topics [${topics.mkString(",")}] with QoS [${qos.mkString(",")}]")
              } catch {
                case e: Exception =>
                  val triggerRecovery = stateLock.synchronized {
                    if (!isStillCurrentLocked()) {
                      logger.warn(
                        s"Ignoring obsolete subscription failure for topics [${topics.mkString(",")}] after disconnect/close",
                        e,
                      )
                      false
                    } else if (isTransientSubscriptionError(e, targetClient, allowTimeoutRecovery)) {
                      logger.warn(
                        s"Subscription to topics [${topics.mkString(",")}] interrupted by transport error; triggering reconnect",
                        e,
                      )
                      true
                    } else {
                      logger.error(s"Failed to subscribe to topics [${topics.mkString(",")}]", e)
                      val _ = fatalError.compareAndSet(null, e)
                      false
                    }
                  }
                  if (triggerRecovery) {
                    onTransientFailure()
                  }
              }
            }
        },
      )
    } catch {
      case _: RejectedExecutionException =>
        logger.debug("Ignoring subscription request because MqttManager is closing")
    }
  }

  private def armSubscribeTimeout(targetClient: IMqttClient): Unit =
    targetClient match {
      case c: MqttClient if subscribeTimeoutMs > 0L =>
        c.setTimeToWait(subscribeTimeoutMs)
      case _ =>
    }

  private def validateSubscriptionGrants(topics: Array[String], grantedQos: Array[Int]): Unit =
    topics.zip(grantedQos).foreach {
      case (topic, granted) if granted == MqttSubscriber.SubAckFailure =>
        throw new ConnectException(s"MQTT broker rejected subscription to topic [$topic] (SUBACK 0x80)")
      case (topic, granted) if requireQos1Grant && granted < 1 =>
        throw new ConnectException(
          s"MQTT broker downgraded subscription to topic [$topic] to QoS $granted; " +
            s"${MqttConfigConstants.MANUAL_ACKS_CONFIG}=true requires granted QoS 1",
        )
      case _ =>
    }

  private def isTransientSubscriptionError(
    e:                    Throwable,
    targetClient:         IMqttClient,
    allowTimeoutRecovery: Boolean,
  ): Boolean =
    e match {
      case _:  ConnectException => false
      case me: MqttException =>
        val code = me.getReasonCode.toShort
        code == MqttException.REASON_CODE_CONNECTION_LOST ||
        code == MqttException.REASON_CODE_CLIENT_NOT_CONNECTED ||
        code == MqttException.REASON_CODE_CLIENT_DISCONNECTING ||
        code == MqttException.REASON_CODE_CLIENT_CLOSED ||
        code == MqttException.REASON_CODE_SERVER_CONNECT_ERROR ||
        (allowTimeoutRecovery && code == MqttException.REASON_CODE_CLIENT_TIMEOUT) ||
        (!targetClient.isConnected && code != MqttException.REASON_CODE_SUBSCRIBE_FAILED)
      case _ => !targetClient.isConnected
    }
}

private[source] object MqttSubscriber {
  val SubAckFailure:           Int  = 0x80
  val DefaultSubscribeTimeout: Long = 30000L
}
