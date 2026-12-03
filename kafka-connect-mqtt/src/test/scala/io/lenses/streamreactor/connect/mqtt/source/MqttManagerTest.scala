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
import io.lenses.streamreactor.connect.converters.source.BytesConverter
import io.lenses.streamreactor.connect.converters.source.Converter
import io.lenses.streamreactor.connect.mqtt.config.MqttSourceSettings
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.mockito.MockitoSugar
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class MqttManagerTest extends AnyWordSpec with Matchers with MockitoSugar {

  private def buildSettings(
    source:            String  = "/test/topic",
    target:            String  = "kafka_topic",
    qos:               Int     = 1,
    throwOnConversion: Boolean = true,
    processDuplicates: Boolean = false,
  ): MqttSourceSettings =
    MqttSourceSettings(
      connection           = "tcp://localhost:1883",
      user                 = None,
      password             = None,
      clientId             = "test-client-id",
      sourcesToConverters  = Map(source -> classOf[BytesConverter].getCanonicalName),
      throwOnConversion    = throwOnConversion,
      kcql                 = Array(s"INSERT INTO $target SELECT * FROM $source"),
      mqttQualityOfService = qos,
      connectionTimeout    = 1000,
      pollingTimeout       = 50,
      cleanSession         = false,
      keepAliveInterval    = 1000,
      sslCACertFile        = None,
      sslCertFile          = None,
      sslCertKeyFile       = None,
      processDuplicates    = processDuplicates,
    )

  private def newManager(
    client:        IMqttClient,
    settings:      MqttSourceSettings     = buildSettings(),
    convertersMap: Map[String, Converter] = Map("/test/topic" -> new BytesConverter),
  ): MqttManager =
    new MqttManager(
      _ => new MqttConnectOptions(),
      convertersMap,
      settings,
      (_, _) => client,
    )

  "The MqttManager" when {
    "calling remplaceSlashes" should {
      "replace all slashes from dynamic MQTT topic name when converting it to a Kafka topic target " in {
        val sources = Array(
          "/I/Love/Kafka",
          "/I/Love/Kafka/Very/Very/Much",
          "Foo/Bar/Baz",
          "/my/topic",
        )

        val kcqlStatements = sources.map {
          t => s"INSERT INTO `$$` SELECT * FROM $t"
        }

        val kcqls = Kcql.parseMultiple(kcqlStatements.mkString("; "))

        val expectedTargets = Array(
          "I_Love_Kafka",
          "I_Love_Kafka_Very_Very_Much",
          "Foo_Bar_Baz",
          "my_topic",
        )

        val cases = kcqls.toArray.lazyZip(sources).lazyZip(expectedTargets)

        cases.map {
          case (kcql: Kcql, source: String, expected: String) =>
            MqttManager.replaceSlashes(kcql, source) should equal(expected)
        }
      }
      "replace $ placeholder in a prefixed target with the sanitized MQTT topic" in {
        val sources = Array(
          "topic/my-device",
          "topic/living_room/sensor",
        )

        val kcqls = Kcql.parseMultiple(
          "INSERT INTO `prefix_$` SELECT * FROM topic/my-device; INSERT INTO `prefix_$` SELECT * FROM topic/living_room/sensor;",
        )

        val expectedTargets = Array(
          "prefix_topic_my-device",
          "prefix_topic_living_room_sensor",
        )

        val cases = kcqls.toArray.lazyZip(sources).lazyZip(expectedTargets)

        cases.map {
          case (kcql: Kcql, source: String, expected: String) =>
            MqttManager.replaceSlashes(kcql, source) should equal(expected)
        }
      }
      "do nothing in other cases and return the actual targeted topic" in {

        val sources = Array("xyz", "zyx")
        val expectedTargets = Array(
          "abc",
          "def",
        )

        val kcqls = Kcql.parseMultiple("INSERT INTO abc SELECT * FROM xyz; INSERT INTO def SELECT * FROM zyx;");

        val cases = kcqls.toArray.lazyZip(sources).lazyZip(expectedTargets)

        cases.map {
          case (kcql: Kcql, source: String, expected: String) =>
            MqttManager.replaceSlashes(kcql, source) should equal(expected)
        }
      }
    }

    "closing" should {
      "always close the Paho client even when disconnect() throws MqttException" in {
        val client = mock[IMqttClient]
        doThrow(new MqttException(MqttException.REASON_CODE_CLIENT_NOT_CONNECTED.toInt)).when(client).disconnect(5000)

        val manager = newManager(client)
        noException should be thrownBy manager.close()

        verify(client).disconnect(5000)
        verify(client).close()
      }

      "attempt disconnectForcibly and retry close when client.close() throws MqttException" in {
        val client = mock[IMqttClient]
        doThrow(new MqttException(MqttException.REASON_CODE_CONNECT_IN_PROGRESS.toInt))
          .doNothing()
          .when(client)
          .close()

        val manager = newManager(client)
        noException should be thrownBy manager.close()

        verify(client).disconnect(5000)
        verify(client).disconnectForcibly(0, 1000)
        verify(client, times(2)).close()
      }

      "propagate terminal MqttException if final close() retry fails" in {
        val client = mock[IMqttClient]
        doThrow(new MqttException(MqttException.REASON_CODE_CONNECT_IN_PROGRESS.toInt)).when(client).close()

        val manager = newManager(client)
        intercept[MqttException] {
          manager.close()
        }

        verify(client).disconnect(5000)
        verify(client).disconnectForcibly(0, 1000)
        verify(client, times(2)).close()
      }
    }
  }
}
