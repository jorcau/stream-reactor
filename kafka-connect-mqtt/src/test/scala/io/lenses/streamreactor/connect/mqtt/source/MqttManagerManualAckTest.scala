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

import io.lenses.streamreactor.connect.converters.source.BytesConverter
import io.lenses.streamreactor.connect.converters.source.Converter
import io.lenses.streamreactor.connect.mqtt.connection.MqttClientConnectionFn
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.source.SourceRecord
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.MqttCallback
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended
import org.eclipse.paho.client.mqttv3.MqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttException
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.{ any => anyArg }
import org.mockito.ArgumentMatchers.anyBoolean
import org.mockito.ArgumentMatchers.anyInt
import org.mockito.MockitoSugar
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.charset.StandardCharsets
import java.util
import java.util.Collections
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.ListHasAsScala

class MqttManagerManualAckTest extends AnyWordSpec with Matchers with MockitoSugar with MqttSourceTestSupport {

  "MqttManager with opt-in manual acknowledgements" should {
    "leave Paho in auto-ack mode by default when manualAcks is false" in {
      val client = mock[IMqttClient]
      when(client.isConnected).thenReturn(true)

      val manager = newManager(client, buildSettings(manualAcks = false))
      try {
        verify(client, never).setManualAcks(anyBoolean())

        manager.messageArrived("/test/topic", buildMessage("default-mode", id = 1, qos = 1))
        val records = new util.LinkedList[SourceRecord]()
        manager.getRecords(records) shouldBe 1

        manager.acknowledge(records.getFirst)
        verify(client, never).messageArrivedComplete(anyInt(), anyInt())
      } finally {
        manager.close()
      }
    }

    "enable manual acks before connecting, disable Paho auto-reconnect, and defer PUBACK until acknowledge()" in {
      val client    = mock[IMqttClient]
      val optCaptor = ArgumentCaptor.forClass(classOf[MqttConnectOptions])
      when(client.isConnected).thenReturn(true)

      val manager = newManager(client, buildSettings(manualAcks = true, processDuplicates = true))
      try {
        val order = inOrder(client)
        order.verify(client).setManualAcks(true)
        order.verify(client).setCallback(anyArg(classOf[MqttCallback]))
        order.verify(client).connect(optCaptor.capture())
        optCaptor.getValue.isAutomaticReconnect shouldBe false

        manager.messageArrived("/test/topic", buildMessage("hello", id = 42, qos = 1))
        verify(client, never).messageArrivedComplete(anyInt(), anyInt())

        val records = new util.LinkedList[SourceRecord]()
        manager.getRecords(records) shouldBe 1
        verify(client, never).messageArrivedComplete(anyInt(), anyInt())

        manager.acknowledge(records.getFirst)
        verify(client, times(1)).messageArrivedComplete(42, 1)

        manager.acknowledge(records.getFirst)
        verify(client, times(1)).messageArrivedComplete(42, 1)
      } finally {
        manager.close()
      }
    }

    "emit QoS 1 PUBACKs strictly in receive order when commitRecord completes out of order" in {
      val client = mock[IMqttClient]
      when(client.isConnected).thenReturn(true)

      val manager = newManager(client, buildSettings(manualAcks = true, processDuplicates = true))
      try {
        manager.messageArrived("/test/topic", buildMessage("first", id = 10, qos = 1))
        manager.messageArrived("/test/topic", buildMessage("second", id = 11, qos = 1))
        manager.messageArrived("/test/topic", buildMessage("third", id = 12, qos = 1))

        val records = new util.LinkedList[SourceRecord]()
        manager.getRecords(records) shouldBe 3

        manager.acknowledge(records.get(1))
        manager.acknowledge(records.get(2))
        verify(client, never).messageArrivedComplete(anyInt(), anyInt())

        manager.acknowledge(records.get(0))
        val order = inOrder(client)
        order.verify(client).messageArrivedComplete(10, 1)
        order.verify(client).messageArrivedComplete(11, 1)
        order.verify(client).messageArrivedComplete(12, 1)
        order.verifyNoMoreInteractions()
      } finally {
        manager.close()
      }
    }

    "recover session on post-ACK DUP=1 delivery per MQTT-4.3.2-2 without emitting a second ambiguous PUBACK" in {
      val client1    = mock[IMqttClient]
      val client2    = mock[IMqttClient]
      val cb1Captor  = ArgumentCaptor.forClass(classOf[MqttCallback])
      val cb2Captor  = ArgumentCaptor.forClass(classOf[MqttCallback])
      val client2Up  = new CountDownLatch(1)
      val clientCall = new AtomicInteger(0)

      when(client1.isConnected).thenReturn(true)
      when(client2.isConnected).thenReturn(true)
      doAnswer { (_: MqttConnectOptions) =>
        client2Up.countDown()
        ()
      }.when(client2).connect(anyArg(classOf[MqttConnectOptions]))

      val manager = new MqttManager(
        _ => new MqttConnectOptions(),
        Map("/test/topic" -> new BytesConverter),
        buildSettings(manualAcks = true, processDuplicates = true),
        (_, _) => if (clientCall.getAndIncrement() == 0) client1 else client2,
        initialReconnectDelayMs = 10L,
      )
      try {
        verify(client1).setCallback(cb1Captor.capture())
        val session1 = cb1Captor.getValue.asInstanceOf[MqttCallbackExtended]

        session1.messageArrived("/test/topic", buildMessage("A", id = 7, qos = 1, duplicate = false))
        val firstBatch = new util.LinkedList[SourceRecord]()
        manager.getRecords(firstBatch) shouldBe 1
        manager.acknowledge(firstBatch.getFirst)
        verify(client1, times(1)).messageArrivedComplete(7, 1)

        session1.messageArrived("/test/topic", buildMessage("A", id = 7, qos = 1, duplicate = true))
        verify(client1, times(1)).messageArrivedComplete(7, 1)

        client2Up.await(5, TimeUnit.SECONDS) shouldBe true
        verify(client2).setCallback(cb2Captor.capture())
        val session2 = cb2Captor.getValue.asInstanceOf[MqttCallbackExtended]

        session2.messageArrived("/test/topic", buildMessage("B", id = 7, qos = 1, duplicate = false))
        session2.messageArrived("/test/topic", buildMessage("C", id = 8, qos = 1, duplicate = false))
        val secondBatch = new util.LinkedList[SourceRecord]()
        manager.getRecords(secondBatch) shouldBe 2
        secondBatch.asScala.map(r => new String(r.value().asInstanceOf[Array[Byte]], StandardCharsets.UTF_8)) shouldBe
          Seq("B", "C")

        manager.acknowledge(secondBatch.get(0))
        manager.acknowledge(secondBatch.get(1))
        verify(client1, times(1)).messageArrivedComplete(7, 1)
        verify(client2, times(1)).messageArrivedComplete(7, 1)
        verify(client2, times(1)).messageArrivedComplete(8, 1)
      } finally {
        manager.close()
      }
    }

    "ignore same-connection QoS 1 retries while original is still pending (for both processDuplicates settings)" in {
      Seq(true, false).foreach { processDupes =>
        val client = mock[IMqttClient]
        when(client.isConnected).thenReturn(true)

        val manager = newManager(client, buildSettings(manualAcks = true, processDuplicates = processDupes))
        try {
          manager.messageArrived("/test/topic", buildMessage("original", id = 7, qos = 1))
          manager.messageArrived("/test/topic", buildMessage("original", id = 7, qos = 1, duplicate = true))

          val records = new util.LinkedList[SourceRecord]()
          manager.getRecords(records) shouldBe 1
          verify(client, never).messageArrivedComplete(anyInt(), anyInt())

          manager.acknowledge(records.getFirst)
          verify(client, times(1)).messageArrivedComplete(7, 1)
        } finally {
          manager.close()
        }
      }
    }

    "never let a delayed callback from a dead ConnectionSession enter or corrupt the replacement session" in {
      val client1    = mock[IMqttClient]
      val client2    = mock[IMqttClient]
      val cb1Captor  = ArgumentCaptor.forClass(classOf[MqttCallback])
      val cb2Captor  = ArgumentCaptor.forClass(classOf[MqttCallback])
      val client2Up  = new CountDownLatch(1)
      val clientCall = new AtomicInteger(0)

      when(client1.isConnected).thenReturn(true)
      when(client2.isConnected).thenReturn(true)
      doAnswer { (_: MqttConnectOptions) =>
        client2Up.countDown()
        ()
      }.when(client2).connect(anyArg(classOf[MqttConnectOptions]))

      val manager = new MqttManager(
        _ => new MqttConnectOptions(),
        Map("/test/topic" -> new BytesConverter),
        buildSettings(manualAcks = true, processDuplicates = true),
        (_, _) => if (clientCall.getAndIncrement() == 0) client1 else client2,
        initialReconnectDelayMs = 10L,
      )
      try {
        verify(client1).setCallback(cb1Captor.capture())
        val session1Callback = cb1Captor.getValue.asInstanceOf[MqttCallbackExtended]

        session1Callback.connectionLost(new RuntimeException("connection 1 lost"))
        client2Up.await(5, TimeUnit.SECONDS) shouldBe true
        verify(client2).setCallback(cb2Captor.capture())
        val session2Callback = cb2Captor.getValue.asInstanceOf[MqttCallbackExtended]

        session1Callback.messageArrived("/test/topic", buildMessage("stale-A", id = 7, qos = 1))

        session2Callback.messageArrived("/test/topic", buildMessage("fresh-B", id = 7, qos = 1))
        session2Callback.messageArrived("/test/topic", buildMessage("fresh-C", id = 8, qos = 1))

        val records = new util.LinkedList[SourceRecord]()
        manager.getRecords(records) shouldBe 2
        records.asScala.map(r => new String(r.value().asInstanceOf[Array[Byte]], StandardCharsets.UTF_8)) shouldBe
          Seq("fresh-B", "fresh-C")

        manager.acknowledge(records.get(0))
        manager.acknowledge(records.get(1))
        verify(client1, never).messageArrivedComplete(anyInt(), anyInt())
        verify(client2, times(1)).messageArrivedComplete(7, 1)
        verify(client2, times(1)).messageArrivedComplete(8, 1)
      } finally {
        manager.close()
      }
    }

    "isolate headers, preserve converter sourceOffset verbatim, and distinguish records across QoS, reconnects, and transactional maps" in {
      val originalOffset = Collections.singletonMap("_mqtt.delivery.seq", "existing")
      val sharedRecord = new SourceRecord(
        Collections.singletonMap("topic", "/test/topic"),
        originalOffset,
        "kafka_topic",
        null,
        null,
        "k",
        null,
        "v",
      )
      val mutatingReusingConverter = new Converter {
        override def convert(
          kafkaTopic:   String,
          sourceTopic:  String,
          messageId:    String,
          bytes:        Array[Byte],
          keys:         Seq[String],
          keyDelimiter: String,
          properties:   Map[String, String],
        ): SourceRecord = {
          sharedRecord.headers().remove("mqtt-id")
          sharedRecord.headers().addString("mqtt-id", messageId)
          sharedRecord
        }
      }

      // Case 1: QoS 0 then QoS 1 + header isolation + untouched sourceOffset + LinkedHashMap equality isolation.
      val client = mock[IMqttClient]
      when(client.isConnected).thenReturn(true)
      val manager = newManager(
        client,
        buildSettings(manualAcks = true, processDuplicates = true),
        Map("/test/topic" -> mutatingReusingConverter),
      )
      try {
        manager.messageArrived("/test/topic", buildMessage("q0", id = 0, qos = 0))
        manager.messageArrived("/test/topic", buildMessage("m1", id = 31, qos = 1))
        manager.messageArrived("/test/topic", buildMessage("m2", id = 32, qos = 1))

        val records = new util.LinkedList[SourceRecord]()
        manager.getRecords(records) shouldBe 3

        // Committing the QoS 0 record must NEVER acknowledge the QoS 1 record.
        manager.acknowledge(records.get(0))
        verify(client, never).messageArrivedComplete(anyInt(), anyInt())

        val r1 = records.get(1)
        val r2 = records.get(2)

        (r1.headers() eq r2.headers()) shouldBe false
        r1.headers().lastWithName("mqtt-id").value() shouldBe "31"
        r2.headers().lastWithName("mqtt-id").value() shouldBe "32"

        r1.sourceOffset().get("_mqtt.delivery.seq") shouldBe "existing"
        r2.sourceOffset().get("_mqtt.delivery.seq") shouldBe "existing"

        val txMap = new util.LinkedHashMap[SourceRecord, String]()
        txMap.put(r1, "meta-1")
        txMap.put(r2, "meta-2")
        txMap.size() shouldBe 2
        (r1 eq r2) shouldBe false
        (r1 == r2) shouldBe false

        manager.acknowledge(r2)
        verify(client, never).messageArrivedComplete(anyInt(), anyInt())
        manager.acknowledge(r1)
        val order = inOrder(client)
        order.verify(client).messageArrivedComplete(31, 1)
        order.verify(client).messageArrivedComplete(32, 1)
      } finally {
        manager.close()
      }

      // Case 2: Reused converter across connection 1 -> reconnect -> connection 2 must not cross-ACK.
      val client1    = mock[IMqttClient]
      val client2    = mock[IMqttClient]
      val cb1Captor  = ArgumentCaptor.forClass(classOf[MqttCallback])
      val cb2Captor  = ArgumentCaptor.forClass(classOf[MqttCallback])
      val client2Up  = new CountDownLatch(1)
      val clientCall = new AtomicInteger(0)

      when(client1.isConnected).thenReturn(true)
      when(client2.isConnected).thenReturn(true)
      doAnswer { (_: MqttConnectOptions) =>
        client2Up.countDown()
        ()
      }.when(client2).connect(anyArg(classOf[MqttConnectOptions]))

      val reconnectMgr = new MqttManager(
        _ => new MqttConnectOptions(),
        Map("/test/topic" -> mutatingReusingConverter),
        buildSettings(manualAcks = true, processDuplicates = true),
        (_, _) => if (clientCall.getAndIncrement() == 0) client1 else client2,
        initialReconnectDelayMs = 10L,
      )
      try {
        verify(client1).setCallback(cb1Captor.capture())
        val s1 = cb1Captor.getValue.asInstanceOf[MqttCallbackExtended]
        s1.messageArrived("/test/topic", buildMessage("c1", id = 7, qos = 1))
        val c1Recs = new util.LinkedList[SourceRecord]()
        reconnectMgr.getRecords(c1Recs) shouldBe 1

        s1.connectionLost(new RuntimeException("drop"))
        client2Up.await(5, TimeUnit.SECONDS) shouldBe true
        verify(client2).setCallback(cb2Captor.capture())
        val s2 = cb2Captor.getValue.asInstanceOf[MqttCallbackExtended]
        s2.messageArrived("/test/topic", buildMessage("c2", id = 7, qos = 1))
        val c2Recs = new util.LinkedList[SourceRecord]()
        reconnectMgr.getRecords(c2Recs) shouldBe 1

        reconnectMgr.acknowledge(c1Recs.getFirst)
        verify(client2, never).messageArrivedComplete(anyInt(), anyInt())

        reconnectMgr.acknowledge(c2Recs.getFirst)
        verify(client2, times(1)).messageArrivedComplete(7, 1)
      } finally {
        reconnectMgr.close()
      }
    }

    "handle DUP=1 redeliveries from a previous connection according to processDuplicates while preserving ACK order" in {
      val clientAllow = mock[IMqttClient]
      when(clientAllow.isConnected).thenReturn(true)
      val managerAllow = newManager(clientAllow, buildSettings(manualAcks = true, processDuplicates = true))
      try {
        managerAllow.messageArrived("/test/topic", buildMessage("redelivered", id = 99, qos = 1, duplicate = true))
        val allowed = new util.LinkedList[SourceRecord]()
        managerAllow.getRecords(allowed) shouldBe 1
        verify(clientAllow, never).messageArrivedComplete(anyInt(), anyInt())

        managerAllow.acknowledge(allowed.getFirst)
        verify(clientAllow, times(1)).messageArrivedComplete(99, 1)
      } finally {
        managerAllow.close()
      }

      val clientSkip = mock[IMqttClient]
      when(clientSkip.isConnected).thenReturn(true)
      val managerSkip = newManager(clientSkip, buildSettings(manualAcks = true, processDuplicates = false))
      try {
        managerSkip.messageArrived("/test/topic", buildMessage("first", id = 100, qos = 1))
        managerSkip.messageArrived("/test/topic", buildMessage("skipped-dup", id = 101, qos = 1, duplicate = true))

        val records = new util.LinkedList[SourceRecord]()
        managerSkip.getRecords(records) shouldBe 1
        verify(clientSkip, never).messageArrivedComplete(anyInt(), anyInt())

        managerSkip.acknowledge(records.getFirst)
        val order = inOrder(clientSkip)
        order.verify(clientSkip).messageArrivedComplete(100, 1)
        order.verify(clientSkip).messageArrivedComplete(101, 1)
      } finally {
        managerSkip.close()
      }
    }

    "not ack on conversion error when throwOnConversion is true, and ack in order when false" in {
      val failingConverter = new Converter {
        override def convert(
          kafkaTopic:   String,
          sourceTopic:  String,
          messageId:    String,
          bytes:        Array[Byte],
          keys:         Seq[String],
          keyDelimiter: String,
          properties:   Map[String, String],
        ): SourceRecord = throw new RuntimeException("bad payload")
      }

      val clientThrow = mock[IMqttClient]
      when(clientThrow.isConnected).thenReturn(true)
      val managerThrow = newManager(
        clientThrow,
        buildSettings(manualAcks = true, throwOnConversion = true, processDuplicates = true),
        Map("/test/topic" -> failingConverter),
      )
      try {
        intercept[RuntimeException] {
          managerThrow.messageArrived("/test/topic", buildMessage("bad", id = 5, qos = 1))
        }
        verify(clientThrow, never).messageArrivedComplete(anyInt(), anyInt())
      } finally {
        managerThrow.close()
      }

      val clientSwallow = mock[IMqttClient]
      when(clientSwallow.isConnected).thenReturn(true)
      val managerSwallow = newManager(
        clientSwallow,
        buildSettings(manualAcks = true, throwOnConversion = false, processDuplicates = true),
        Map("/test/topic" -> failingConverter),
      )
      try {
        managerSwallow.messageArrived("/test/topic", buildMessage("bad", id = 6, qos = 1))
        verify(clientSwallow, times(1)).messageArrivedComplete(6, 1)
      } finally {
        managerSwallow.close()
      }
    }

    "serialize in-flight acknowledge() against close() and ignore deliveries or acks after close()" in {
      val client            = mock[IMqttClient]
      val ackEntered        = new CountDownLatch(1)
      val releaseAck        = new CountDownLatch(1)
      val disconnectStarted = new CountDownLatch(1)

      when(client.isConnected).thenReturn(true)
      doAnswer { (_: Int, _: Int) =>
        ackEntered.countDown()
        releaseAck.await(5, TimeUnit.SECONDS)
        ()
      }.when(client).messageArrivedComplete(21, 1)
      doAnswer { (_: Long) =>
        disconnectStarted.countDown()
        ()
      }.when(client).disconnect(5000)

      val manager = newManager(client, buildSettings(manualAcks = true, processDuplicates = true))
      manager.messageArrived("/test/topic", buildMessage("first", id = 21, qos = 1))
      manager.messageArrived("/test/topic", buildMessage("second", id = 22, qos = 1))
      val records = new util.LinkedList[SourceRecord]()
      manager.getRecords(records) shouldBe 2

      val ackThread = new Thread(() => manager.acknowledge(records.get(0)))
      ackThread.start()
      ackEntered.await(5, TimeUnit.SECONDS) shouldBe true

      val closeThread = new Thread(() => manager.close())
      closeThread.start()

      disconnectStarted.await(150, TimeUnit.MILLISECONDS) shouldBe false

      releaseAck.countDown()
      ackThread.join(5000)
      closeThread.join(5000)

      disconnectStarted.getCount shouldBe 0L

      manager.messageArrived("/test/topic", buildMessage("late", id = 23, qos = 1))
      val afterClose = new util.LinkedList[SourceRecord]()
      manager.getRecords(afterClose) shouldBe 0
      manager.acknowledge(records.get(1))
      verify(client, times(1)).messageArrivedComplete(21, 1)
      verify(client, never).messageArrivedComplete(22, 1)
      verify(client, never).messageArrivedComplete(23, 1)
    }

    "close each client at most once when close() interrupts an in-progress reconnect" in {
      val client1         = mock[IMqttClient]
      val client2         = mock[IMqttClient]
      val cb1Captor       = ArgumentCaptor.forClass(classOf[MqttCallback])
      val connect2Entered = new CountDownLatch(1)
      val releaseConnect2 = new CountDownLatch(1)
      val clientCall      = new AtomicInteger(0)

      doAnswer { (_: MqttConnectOptions) =>
        connect2Entered.countDown()
        releaseConnect2.await(5, TimeUnit.SECONDS)
        throw new MqttException(MqttException.REASON_CODE_CLIENT_CLOSED.toInt)
      }.when(client2).connect(anyArg(classOf[MqttConnectOptions]))
      doAnswer { (_: Long) =>
        releaseConnect2.countDown()
        ()
      }.when(client2).disconnect(5000)

      val manager = new MqttManager(
        _ => new MqttConnectOptions(),
        Map("/test/topic" -> new BytesConverter),
        buildSettings(manualAcks = true, processDuplicates = true),
        (_, _) => if (clientCall.getAndIncrement() == 0) client1 else client2,
        initialReconnectDelayMs = 10L,
      )

      verify(client1).setCallback(cb1Captor.capture())
      cb1Captor.getValue.asInstanceOf[MqttCallbackExtended].connectionLost(new RuntimeException("drop"))
      connect2Entered.await(5, TimeUnit.SECONDS) shouldBe true

      manager.close()
      verify(client1, times(1)).close()
      verify(client2, times(1)).close()
    }

    "surface ConnectException when broker downgrades SUBACK to QoS 0 while manualAcks is enabled" in {
      val broker = new LoopbackMqttBroker(
        onSubscribe = (conn, packetId, _) => conn.sendSubAck(packetId, Array(0)),
      )
      try {
        val settings = buildSettings(manualAcks = true, processDuplicates = true).copy(
          connection     = broker.uri,
          pollingTimeout = 50,
        )
        val manager =
          new MqttManager(MqttClientConnectionFn.apply, Map("/test/topic" -> new BytesConverter), settings)
        try {
          val err = eventuallyThrows[ConnectException] {
            val records = new util.LinkedList[SourceRecord]()
            val _       = manager.getRecords(records)
          }
          err.getCause.getMessage should include("downgraded")
        } finally {
          manager.close()
        }
      } finally {
        broker.close()
      }
    }

    "recover via reconnect when broker withholds SUBACK past subscribeTimeoutMs while manualAcks is enabled" in {
      val broker = new LoopbackMqttBroker(
        onSubscribe = (conn, packetId, _) =>
          if (conn.connNumber == 1) {
            // Withhold SUBACK on connection 1 (keep socket alive answering pings).
          } else {
            conn.sendSubAck(packetId, Array(1))
            conn.sendPublish("/test/topic", "after-timeout".getBytes(StandardCharsets.UTF_8), qos = 1, packetId = 1)
          },
      )
      try {
        val settings = buildSettings(manualAcks = true, processDuplicates = true).copy(
          connection        = broker.uri,
          pollingTimeout    = 50,
          keepAliveInterval = 1,
        )
        val manager = new MqttManager(
          MqttClientConnectionFn.apply,
          Map("/test/topic" -> new BytesConverter),
          settings,
          (serverUri, clientId) => new MqttClient(serverUri, clientId, new MemoryPersistence()),
          initialReconnectDelayMs = 20L,
          subscribeTimeoutMs      = 300L,
        )
        try {
          val records = pollUntilCount(manager, 1)
          records.size() shouldBe 1
          new String(records.get(0).value().asInstanceOf[Array[Byte]],
                     StandardCharsets.UTF_8,
          ) shouldBe "after-timeout"
          broker.connectionCount should be >= 2
        } finally {
          manager.close()
        }
      } finally {
        broker.close()
      }
    }

    "apply exponential backoff across repeated disconnects at SUBSCRIBE and reset after successful SUBACK" in {
      val subscribeTimestamps = new CopyOnWriteArrayList[Long]()
      val conn4Ref            = new AtomicReference[LoopbackMqttConnection](null)
      val broker = new LoopbackMqttBroker(
        onSubscribe = (conn, packetId, _) => {
          subscribeTimestamps.add(System.nanoTime())
          conn.connNumber match {
            case 1 | 2 | 3 =>
              conn.close()
            case 4 =>
              conn4Ref.set(conn)
              conn.sendSubAck(packetId, Array(1))
              conn.sendPublish("/test/topic", "before-reset".getBytes(StandardCharsets.UTF_8), qos = 1, packetId = 1)
            case 5 =>
              // Fail SUBSCRIBE again after the successful SUBACK on connection 4 to verify backoff reset.
              conn.close()
            case _ =>
              conn.sendSubAck(packetId, Array(1))
              conn.sendPublish("/test/topic", "after-reset".getBytes(StandardCharsets.UTF_8), qos = 1, packetId = 2)
          }
        },
      )
      try {
        val settings = buildSettings(manualAcks = true, processDuplicates = true).copy(
          connection     = broker.uri,
          pollingTimeout = 50,
        )
        val manager = new MqttManager(
          MqttClientConnectionFn.apply,
          Map("/test/topic" -> new BytesConverter),
          settings,
          (serverUri, clientId) => new MqttClient(serverUri, clientId, new MemoryPersistence()),
          initialReconnectDelayMs = 100L,
        )
        try {
          val first = pollUntilCount(manager, 1, timeoutMs = 10000L)
          first.size() shouldBe 1
          new String(first.get(0).value().asInstanceOf[Array[Byte]], StandardCharsets.UTF_8) shouldBe "before-reset"

          // Drop connection 4 after successful SUBACK; connection 5 fails at SUBSCRIBE and connection 6 succeeds.
          conn4Ref.get().close()

          val second = pollUntilCount(manager, 1, timeoutMs = 10000L)
          second.size() shouldBe 1
          new String(second.get(0).value().asInstanceOf[Array[Byte]], StandardCharsets.UTF_8) shouldBe "after-reset"

          val times = subscribeTimestamps.asScala.toSeq
          times.size shouldBe 6

          // Pre-reset exponential waits before attempts 2, 3, 4: 100ms, 200ms, 400ms.
          val wait3Ms        = TimeUnit.NANOSECONDS.toMillis(times(3) - times(2))
          val preResetSpanMs = TimeUnit.NANOSECONDS.toMillis(times(3) - times(0))
          wait3Ms should be >= 350L
          preResetSpanMs should be >= 650L

          // Post-reset wait between attempt 5 (failed SUBSCRIBE) and attempt 6 resets to 100ms (well below 800ms).
          val postResetWaitMs = TimeUnit.NANOSECONDS.toMillis(times(5) - times(4))
          postResetWaitMs should be >= 80L
          postResetWaitMs should be < 550L
        } finally {
          manager.close()
        }
      } finally {
        broker.close()
      }
    }

    "reconnect with a fresh Paho client on connection loss and process reused packet ID 7 cleanly" in {
      val secondConnReady = new CountDownLatch(1)
      val secondPubAck7   = new CountDownLatch(1)
      val conn1Ref        = new AtomicReference[LoopbackMqttConnection](null)
      val conn2Ref        = new AtomicReference[LoopbackMqttConnection](null)

      val broker = new LoopbackMqttBroker(
        onSubscribe = (conn, packetId, _) => {
          conn.sendSubAck(packetId, Array(1))
          if (conn.connNumber == 1) {
            conn1Ref.set(conn)
            conn.sendPublish("/test/topic", "A".getBytes(StandardCharsets.UTF_8), qos = 1, packetId = 7, dup = false)
          } else if (conn.connNumber == 2) {
            conn2Ref.set(conn)
            secondConnReady.countDown()
            conn.sendPublish("/test/topic", "B".getBytes(StandardCharsets.UTF_8), qos = 1, packetId = 7, dup = false)
          }
        },
        onPubAck = (conn, packetId) =>
          if (conn.connNumber == 2 && packetId == 7) {
            secondPubAck7.countDown()
          },
      )
      try {
        val settings = buildSettings(manualAcks = true, processDuplicates = true).copy(
          connection     = broker.uri,
          pollingTimeout = 50,
        )
        val manager = new MqttManager(
          MqttClientConnectionFn.apply,
          Map("/test/topic" -> new BytesConverter),
          settings,
          (serverUri, clientId) => new MqttClient(serverUri, clientId, new MemoryPersistence()),
          initialReconnectDelayMs = 20L,
        )
        try {
          val first = pollUntilCount(manager, 1)
          new String(first.get(0).value().asInstanceOf[Array[Byte]], StandardCharsets.UTF_8) shouldBe "A"

          conn1Ref.get().close()
          secondConnReady.await(5, TimeUnit.SECONDS) shouldBe true

          val second = pollUntilCount(manager, 1)
          new String(second.get(0).value().asInstanceOf[Array[Byte]], StandardCharsets.UTF_8) shouldBe "B"

          manager.acknowledge(first.get(0))
          secondPubAck7.await(150, TimeUnit.MILLISECONDS) shouldBe false

          manager.acknowledge(second.get(0))
          secondPubAck7.await(5, TimeUnit.SECONDS) shouldBe true
          conn2Ref.get().receivedPubAcks.asScala.toSeq shouldBe Seq(7)
        } finally {
          manager.close()
        }
      } finally {
        broker.close()
      }
    }
  }
}
