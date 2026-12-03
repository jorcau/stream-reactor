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
import io.lenses.streamreactor.connect.mqtt.connection.MqttClientConnectionFn
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.source.SourceRecord
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.mockito.ArgumentMatchers.{ any => anyArg }
import org.mockito.MockitoSugar
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.charset.StandardCharsets
import java.util
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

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
      subscribeTimeoutMs = 300L,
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

    "handling connectComplete and SUBACK validation" should {
      "run client.subscribe() off the callback thread without blocking connectComplete()" in {
        val client            = mock[IMqttClient]
        val subscribeStarted  = new CountDownLatch(1)
        val allowSubComplete  = new CountDownLatch(1)
        val subscribeFinished = new CountDownLatch(1)

        doAnswer { (_: Array[String], _: Array[Int]) =>
          subscribeStarted.countDown()
          allowSubComplete.await(5, TimeUnit.SECONDS)
          subscribeFinished.countDown()
          ()
        }.when(client).subscribe(anyArg(classOf[Array[String]]), anyArg(classOf[Array[Int]]))

        val manager = newManager(client)
        try {
          val connectCompleteReturned = new CountDownLatch(1)
          val callbackThread = new Thread {
            override def run(): Unit = {
              manager.connectComplete(reconnect = true, "tcp://localhost:1883")
              connectCompleteReturned.countDown()
            }
          }
          callbackThread.start()

          // Must return immediately while subscribe() is still blocked on allowSubComplete.
          connectCompleteReturned.await(1, TimeUnit.SECONDS) shouldBe true
          subscribeStarted.await(2, TimeUnit.SECONDS) shouldBe true
          subscribeFinished.getCount shouldBe 1L

          (1 to 16).foreach { i =>
            val msg = new MqttMessage(s"backlog-$i".getBytes)
            msg.setId(i)
            msg.setQos(1)
            manager.messageArrived("/test/topic", msg)
          }

          val records = new util.LinkedList[SourceRecord]()
          manager.getRecords(records) shouldBe 16

          allowSubComplete.countDown()
          subscribeFinished.await(2, TimeUnit.SECONDS) shouldBe true
        } finally {
          allowSubComplete.countDown()
          manager.close()
        }
      }

      "ignore connectComplete after close() has been called" in {
        val client  = mock[IMqttClient]
        val manager = newManager(client)
        manager.close()

        manager.connectComplete(reconnect = true, "tcp://localhost:1883")
        verify(client, never).subscribe(anyArg(classOf[Array[String]]), anyArg(classOf[Array[Int]]))
      }

      "ignore obsolete subscription failure after connectionLost() moves to a newer generation" in {
        val client           = mock[IMqttClient]
        val subscribeStarted = new CountDownLatch(1)
        val allowSubFail     = new CountDownLatch(1)
        val failureDone      = new CountDownLatch(1)

        doAnswer { (_: Array[String], _: Array[Int]) =>
          subscribeStarted.countDown()
          allowSubFail.await(5, TimeUnit.SECONDS)
          failureDone.countDown()
          throw new MqttException(MqttException.REASON_CODE_SUBSCRIBE_FAILED.toInt)
        }.when(client).subscribe(anyArg(classOf[Array[String]]), anyArg(classOf[Array[Int]]))

        val manager = newManager(client)
        try {
          manager.connectComplete(reconnect = false, "tcp://localhost:1883")
          subscribeStarted.await(2, TimeUnit.SECONDS) shouldBe true

          manager.connectionLost(new RuntimeException("transient drop"))
          allowSubFail.countDown()
          failureDone.await(2, TimeUnit.SECONDS) shouldBe true
          Thread.sleep(50)

          val records = new util.LinkedList[SourceRecord]()
          noException should be thrownBy manager.getRecords(records)
        } finally {
          allowSubFail.countDown()
          manager.close()
        }
      }

      "deliver >10 queued QoS 1 messages ahead of SUBACK over real Paho 1.2.5 without deadlocking" in {
        val broker = new LoopbackMqttBroker(
          onSubscribe = (conn, packetId, _) => {
            // Replay 16 QoS 1 publications BEFORE sending SUBACK to fill Paho's 10-slot callback queue.
            (1 to 16).foreach { i =>
              conn.sendPublish("/test/topic", s"replay-$i".getBytes(StandardCharsets.UTF_8), qos = 1, packetId = i)
            }
            conn.sendSubAck(packetId, Array(1))
          },
        )
        try {
          val settings = buildSettings().copy(connection = broker.uri)
          val manager =
            new MqttManager(MqttClientConnectionFn.apply, Map("/test/topic" -> new BytesConverter), settings)
          try {
            val collected = new util.LinkedList[SourceRecord]()
            val deadline  = System.currentTimeMillis() + 5000L
            while (collected.size() < 16 && System.currentTimeMillis() < deadline) {
              val _ = manager.getRecords(collected)
            }
            collected.size() shouldBe 16
            broker.connectionCount shouldBe 1
          } finally {
            manager.close()
          }
        } finally {
          broker.close()
        }
      }

      "recover cleanly when the broker drops the socket after SUBSCRIBE and before SUBACK" in {
        val broker = new LoopbackMqttBroker(
          onSubscribe = (conn, packetId, _) =>
            if (conn.connNumber == 1) {
              conn.close()
            } else {
              conn.sendSubAck(packetId, Array(1))
              conn.sendPublish("/test/topic", "after-drop".getBytes(StandardCharsets.UTF_8), qos = 1, packetId = 1)
            },
        )
        try {
          val settings = buildSettings().copy(connection = broker.uri, pollingTimeout = 50)
          val manager =
            new MqttManager(MqttClientConnectionFn.apply, Map("/test/topic" -> new BytesConverter), settings)
          try {
            val collected = new util.LinkedList[SourceRecord]()
            val deadline  = System.currentTimeMillis() + 10000L
            while (collected.isEmpty && System.currentTimeMillis() < deadline) {
              val _ = manager.getRecords(collected)
            }
            collected.size() shouldBe 1
            new String(collected.get(0).value().asInstanceOf[Array[Byte]], StandardCharsets.UTF_8) shouldBe "after-drop"
            broker.connectionCount should be >= 2
          } finally {
            manager.close()
          }
        } finally {
          broker.close()
        }
      }

      "surface ConnectException from getRecords() on single-filter SUBACK 0x80 rejection" in {
        val broker = new LoopbackMqttBroker(
          onSubscribe = (conn, packetId, _) => conn.sendSubAck(packetId, Array(0x80)),
        )
        try {
          val settings = buildSettings().copy(connection = broker.uri, pollingTimeout = 50)
          val manager =
            new MqttManager(MqttClientConnectionFn.apply, Map("/test/topic" -> new BytesConverter), settings)
          try {
            val err = eventuallyThrows[ConnectException] {
              val records = new util.LinkedList[SourceRecord]()
              val _       = manager.getRecords(records)
            }
            err.getCause should not be null
          } finally {
            manager.close()
          }
        } finally {
          broker.close()
        }
      }

      "surface ConnectException from getRecords() on partial multi-filter SUBACK [1, 0x80] rejection" in {
        val broker = new LoopbackMqttBroker(
          onSubscribe = (conn, packetId, _) => conn.sendSubAck(packetId, Array(1, 0x80)),
        )
        try {
          val converters = Map("/topic/a" -> new BytesConverter, "/topic/b" -> new BytesConverter)
          val settings = buildSettings().copy(
            connection          = broker.uri,
            pollingTimeout      = 50,
            sourcesToConverters = converters.map { case (k, v) => k -> v.getClass.getCanonicalName },
            kcql                = Array("INSERT INTO k_a SELECT * FROM /topic/a", "INSERT INTO k_b SELECT * FROM /topic/b"),
          )
          val manager = new MqttManager(MqttClientConnectionFn.apply, converters, settings)
          try {
            val err = eventuallyThrows[ConnectException] {
              val records = new util.LinkedList[SourceRecord]()
              val _       = manager.getRecords(records)
            }
            err.getCause.getMessage should include("0x80")
          } finally {
            manager.close()
          }
        } finally {
          broker.close()
        }
      }

      "surface ConnectException from getRecords() when broker withholds SUBACK past subscribeTimeoutMs" in {
        // Broker accepts SUBSCRIBE and answers PINGREQ, but never sends SUBACK.
        val broker = new LoopbackMqttBroker(
          onSubscribe = (_, _, _) => (),
        )
        try {
          val settings = buildSettings().copy(connection = broker.uri, pollingTimeout = 50, keepAliveInterval = 1)
          val manager = new MqttManager(
            MqttClientConnectionFn.apply,
            Map("/test/topic" -> new BytesConverter),
            settings,
            (serverUri, clientId) => new MqttClient(serverUri, clientId, new MemoryPersistence()),
            subscribeTimeoutMs = 300L,
          )
          try {
            val err = eventuallyThrows[ConnectException] {
              val records = new util.LinkedList[SourceRecord]()
              val _       = manager.getRecords(records)
            }
            err.getCause shouldBe a[MqttException]
            err.getCause.asInstanceOf[MqttException].getReasonCode shouldBe MqttException.REASON_CODE_CLIENT_TIMEOUT.toInt
          } finally {
            manager.close()
          }
        } finally {
          broker.close()
        }
      }
    }
  }

  private def eventuallyThrows[T <: Throwable](body: => Unit, timeoutMs: Long = 5000L)(implicit mf: Manifest[T]): T = {
    val deadline = System.currentTimeMillis() + timeoutMs
    var caught: Option[T] = None
    while (caught.isEmpty && System.currentTimeMillis() < deadline) {
      try {
        body
        Thread.sleep(25)
      } catch {
        case e: Throwable if mf.runtimeClass.isInstance(e) =>
          caught = Some(e.asInstanceOf[T])
      }
    }
    caught.getOrElse(fail(s"Expected ${mf.runtimeClass.getSimpleName} within ${timeoutMs}ms"))
  }
}
