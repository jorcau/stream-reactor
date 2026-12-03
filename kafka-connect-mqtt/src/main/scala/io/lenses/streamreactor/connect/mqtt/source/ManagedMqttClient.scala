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
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.MqttException

import java.util.concurrent.atomic.AtomicBoolean

private[source] final class ManagedMqttClient(val client: IMqttClient) extends StrictLogging {
  private val closed = new AtomicBoolean(false)

  def claimClose(): Boolean = closed.compareAndSet(false, true)

  def closeStrict(): Unit =
    if (claimClose()) {
      try {
        client.disconnect(5000)
      } catch {
        case e: MqttException =>
          logger.warn("Error while disconnecting MQTT client during close", e)
      } finally {
        try {
          client.close()
        } catch {
          case e: MqttException =>
            logger.warn("Error while closing MQTT client, attempting forced disconnect and close", e)
            try {
              client.disconnectForcibly(0, 1000)
            } catch {
              case ex: MqttException =>
                logger.warn("Error during forced MQTT client disconnect", ex)
            }
            client.close()
        }
      }
    }

  def closeBestEffort(): Unit =
    if (claimClose()) {
      try {
        client.disconnectForcibly(0, 1000)
      } catch {
        case e: MqttException =>
          logger.warn("Error while forcibly disconnecting replaced MQTT client", e)
      } finally {
        try {
          client.close()
        } catch {
          case e: MqttException =>
            logger.warn("Error while closing replaced MQTT client", e)
        }
      }
    }
}
