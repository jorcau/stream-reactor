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

import io.lenses.streamreactor.connect.converters.source.Converter
import io.lenses.streamreactor.connect.mqtt.config.MqttConfigConstants
import io.lenses.streamreactor.connect.mqtt.config.MqttSourceSettings
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.connect.source.SourceTaskContext
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.mockito.ArgumentMatchers.anyInt
import org.mockito.MockitoSugar
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import scala.jdk.CollectionConverters.MapHasAsJava

class MqttSourceTaskTest extends AnyWordSpec with Matchers with MockitoSugar with MqttSourceTestSupport {

  "MqttSourceTask" should {
    "delegate commitRecord to MqttManager.acknowledge for committed and filtered records" in {
      val client = mock[IMqttClient]
      when(client.isConnected).thenReturn(true)

      var createdManager: Option[MqttManager] = None
      val task = new MqttSourceTask {
        override private[source] def createMqttManager(
          convertersMap: Map[String, Converter],
          settings:      MqttSourceSettings,
        ): MqttManager = {
          val mgr = new MqttManager(_ => new MqttConnectOptions(), convertersMap, settings, (_, _) => client, 10L)
          createdManager = Some(mgr)
          mgr
        }
      }

      val props = Map(
        MqttConfigConstants.HOSTS_CONFIG           -> "tcp://localhost:1883",
        MqttConfigConstants.KCQL_CONFIG            -> "INSERT INTO kafka_topic SELECT * FROM /test/topic",
        MqttConfigConstants.QS_CONFIG              -> "1",
        MqttConfigConstants.CLEAN_SESSION_CONFIG   -> "false",
        MqttConfigConstants.CLIENT_ID_CONFIG       -> "test-task-client",
        MqttConfigConstants.PROCESS_DUPES_CONFIG   -> "true",
        MqttConfigConstants.MANUAL_ACKS_CONFIG     -> "true",
        MqttConfigConstants.POLLING_TIMEOUT_CONFIG -> "50",
      ).asJava

      val context = mock[SourceTaskContext]
      when(context.configs()).thenReturn(props)
      task.initialize(context)
      task.start(props)

      createdManager.get.messageArrived("/test/topic", buildMessage("task-msg-1", id = 77, qos = 1))
      createdManager.get.messageArrived("/test/topic", buildMessage("task-msg-2", id = 78, qos = 1))
      val polled = task.poll()
      polled.size() shouldBe 2
      verify(client, never).messageArrivedComplete(anyInt(), anyInt())

      val metadata = new RecordMetadata(new TopicPartition("kafka_topic", 0), 0L, 0, 0L, 0, 0)
      task.commitRecord(polled.get(0), metadata)
      verify(client, times(1)).messageArrivedComplete(77, 1)

      task.commitRecord(polled.get(1), null)
      verify(client, times(1)).messageArrivedComplete(78, 1)

      task.stop()
      verify(client).disconnect(5000)
      verify(client).close()
    }
  }
}
