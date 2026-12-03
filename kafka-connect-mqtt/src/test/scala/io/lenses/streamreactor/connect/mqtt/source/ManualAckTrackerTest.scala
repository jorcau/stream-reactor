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

import org.apache.kafka.connect.source.SourceRecord
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.util
import java.util.Collections
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable.ArrayBuffer

class ManualAckTrackerTest extends AnyWordSpec with Matchers {

  private def newRecord(value: String, offset: util.Map[String, _] = Collections.emptyMap()): SourceRecord =
    new SourceRecord(
      Collections.singletonMap("topic", "/test/topic"),
      offset,
      "kafka_topic",
      null,
      null,
      "k",
      null,
      value,
    )

  "ManualAckTracker" should {
    "defer PUBACK until acknowledge() and ignore duplicate acknowledgements" in {
      val tracker = new ManualAckTracker()
      val seq     = new AtomicLong(0L)
      val acked   = ArrayBuffer.empty[(Int, Int)]
      val emitAck = (id: Int, qos: Int) => { acked += ((id, qos)); true }

      val record = ManualAckTracker.wrapDeliveryRecord(newRecord("hello"), seq)
      tracker.admit(42, qos = 1, isDup = false, "/test/topic") shouldBe ManualAckTracker.AdmissionAction.Process
      tracker.registerDelivery(42, qos = 1, isDup = false, record) shouldBe true
      acked shouldBe empty

      tracker.acknowledge(record, emitAck)
      acked shouldBe Seq((42, 1))

      tracker.acknowledge(record, emitAck)
      acked shouldBe Seq((42, 1))
    }

    "emit QoS 1 PUBACKs strictly in receive order when records commit out of order" in {
      val tracker = new ManualAckTracker()
      val seq     = new AtomicLong(0L)
      val acked   = ArrayBuffer.empty[(Int, Int)]
      val emitAck = (id: Int, qos: Int) => { acked += ((id, qos)); true }

      val r1 = ManualAckTracker.wrapDeliveryRecord(newRecord("first"), seq)
      val r2 = ManualAckTracker.wrapDeliveryRecord(newRecord("second"), seq)
      val r3 = ManualAckTracker.wrapDeliveryRecord(newRecord("third"), seq)

      tracker.registerDelivery(10, qos = 1, isDup = false, r1) shouldBe true
      tracker.registerDelivery(11, qos = 1, isDup = false, r2) shouldBe true
      tracker.registerDelivery(12, qos = 1, isDup = false, r3) shouldBe true

      tracker.acknowledge(r2, emitAck)
      tracker.acknowledge(r3, emitAck)
      acked shouldBe empty

      tracker.acknowledge(r1, emitAck)
      acked shouldBe Seq((10, 1), (11, 1), (12, 1))
    }

    "preserve receive-order PUBACKs when completeWithoutRecord follows an uncommitted record" in {
      val tracker = new ManualAckTracker()
      val seq     = new AtomicLong(0L)
      val acked   = ArrayBuffer.empty[(Int, Int)]
      val emitAck = (id: Int, qos: Int) => { acked += ((id, qos)); true }

      val r1 = ManualAckTracker.wrapDeliveryRecord(newRecord("first"), seq)
      tracker.registerDelivery(100, qos = 1, isDup = false, r1) shouldBe true
      tracker.completeWithoutRecord(101, qos = 1, isDup = true, emitAck)
      acked shouldBe empty

      tracker.acknowledge(r1, emitAck)
      acked shouldBe Seq((100, 1), (101, 1))
    }

    "ignore in-flight same-connection DUP=1 retries and request session recovery on post-ACK DUP=1" in {
      val tracker = new ManualAckTracker()
      val seq     = new AtomicLong(0L)
      val acked   = ArrayBuffer.empty[(Int, Int)]
      val emitAck = (id: Int, qos: Int) => { acked += ((id, qos)); true }

      val r1 = ManualAckTracker.wrapDeliveryRecord(newRecord("A"), seq)
      tracker.admit(7, qos = 1, isDup = false, "/test/topic") shouldBe ManualAckTracker.AdmissionAction.Process
      tracker.registerDelivery(7, qos = 1, isDup = false, r1) shouldBe true

      // Same-connection retry while still pending.
      tracker.admit(7, qos = 1, isDup = true, "/test/topic") shouldBe ManualAckTracker.AdmissionAction.Ignore

      // Commit and emit PUBACK(7).
      tracker.acknowledge(r1, emitAck)
      acked shouldBe Seq((7, 1))

      // Post-ACK DUP=1 must trigger session recovery per MQTT-4.3.2-2.
      tracker.admit(7, qos = 1, isDup = true, "/test/topic") shouldBe ManualAckTracker.AdmissionAction.RecoverSession
    }

    "request session recovery on non-compliant DUP=0 collision for a still-in-flight packet ID" in {
      val tracker = new ManualAckTracker()
      val seq     = new AtomicLong(0L)

      val r1 = ManualAckTracker.wrapDeliveryRecord(newRecord("first"), seq)
      tracker.registerDelivery(7, qos = 1, isDup = false, r1) shouldBe true

      tracker.admit(7, qos = 1, isDup = false, "/test/topic") shouldBe ManualAckTracker.AdmissionAction.RecoverSession
      tracker.registerDelivery(
        7,
        qos   = 1,
        isDup = false,
        ManualAckTracker.wrapDeliveryRecord(newRecord("collision"), seq),
      ) shouldBe false
    }

    "not mark packet ID as acked when emitAck returns false, and clear all state on clear()" in {
      val tracker = new ManualAckTracker()
      val seq     = new AtomicLong(0L)

      val r1 = ManualAckTracker.wrapDeliveryRecord(newRecord("A"), seq)
      tracker.registerDelivery(7, qos = 1, isDup = false, r1) shouldBe true
      tracker.acknowledge(r1, (_, _) => false)

      // Because PUBACK was not emitted, a DUP=1 delivery is processed rather than treated as post-ACK.
      tracker.admit(7, qos = 1, isDup = true, "/test/topic") shouldBe ManualAckTracker.AdmissionAction.Process

      val r2 = ManualAckTracker.wrapDeliveryRecord(newRecord("B"), seq)
      tracker.registerDelivery(8, qos = 1, isDup = false, r2) shouldBe true
      tracker.acknowledge(r2, (_, _) => true)
      tracker.admit(8, qos = 1, isDup = true, "/test/topic") shouldBe ManualAckTracker.AdmissionAction.RecoverSession

      tracker.clear()
      tracker.admit(8, qos = 1, isDup = true, "/test/topic") shouldBe ManualAckTracker.AdmissionAction.Process
    }

    "wrap delivery records with isolated headers, verbatim sourceOffset, and distinct transactional map keys" in {
      val seq            = new AtomicLong(0L)
      val originalOffset = Collections.singletonMap("_mqtt.delivery.seq", "existing")
      val shared         = newRecord("v", originalOffset)

      shared.headers().addString("mqtt-id", "31")
      val r1 = ManualAckTracker.wrapDeliveryRecord(shared, seq)

      shared.headers().remove("mqtt-id")
      shared.headers().addString("mqtt-id", "32")
      val r2 = ManualAckTracker.wrapDeliveryRecord(shared, seq)

      (r1.headers() eq r2.headers()) shouldBe false
      r1.headers().lastWithName("mqtt-id").value() shouldBe "31"
      r2.headers().lastWithName("mqtt-id").value() shouldBe "32"

      r1.sourceOffset().get("_mqtt.delivery.seq") shouldBe "existing"
      r2.sourceOffset().get("_mqtt.delivery.seq") shouldBe "existing"

      // Simulate ExactlyOnceWorkerSourceTask LinkedHashMap<SourceRecord, String>.
      val txMap = new util.LinkedHashMap[SourceRecord, String]()
      txMap.put(r1, "meta-1")
      txMap.put(r2, "meta-2")
      txMap.size() shouldBe 2
      (r1 eq r2) shouldBe false
      (r1 == r2) shouldBe false
      (r1 == shared) shouldBe false
    }
  }
}
