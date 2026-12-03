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
import org.apache.kafka.connect.data.Schema
import org.apache.kafka.connect.header.Header
import org.apache.kafka.connect.source.SourceRecord

import java.util
import java.util.concurrent.atomic.AtomicLong

/**
 * Caller-synchronized QoS 1 delivery tracker for a single MQTT connection session.
 *
 * Tracks in-flight packet IDs, enforces strict receive-order PUBACK emission
 * (MQTT 3.1.1 section 4.6, MQTT-4.6.0-2), suppresses in-flight same-connection
 * DUP=1 retries, and requests clean session recovery on ambiguous post-ACK DUP=1
 * deliveries (MQTT-4.3.2-2) or non-compliant DUP=0 collisions.
 */
private[source] final class ManualAckTracker extends StrictLogging {
  private val inFlightByPacketId = new util.HashMap[Int, ManualAckTracker.DeliverySlot]()
  private val receiveOrder       = new util.ArrayDeque[ManualAckTracker.DeliverySlot]()
  private val recordToSlot       = new util.IdentityHashMap[SourceRecord, ManualAckTracker.DeliverySlot]()
  private val ackedPacketIds     = new util.BitSet(65536)

  def admit(packetId: Int, qos: Int, isDup: Boolean, topic: String): ManualAckTracker.AdmissionAction =
    if (qos <= 0) {
      ManualAckTracker.AdmissionAction.Process
    } else {
      val inFlight = inFlightByPacketId.containsKey(packetId)
      val acked    = ackedPacketIds.get(packetId)
      if (isDup) {
        if (inFlight) {
          logger.debug(
            s"Ignoring in-flight retry for MQTT message id=$packetId on topic [$topic]; awaiting Kafka commit",
          )
          ManualAckTracker.AdmissionAction.Ignore
        } else if (acked) {
          // Per MQTT-4.3.2-2, a DUP=1 delivery after PUBACK cannot safely be ignored forever (the broker
          // may not have received PUBACK) nor safely double-ACKed (which could ACK a reused packet ID).
          // Recover the session cleanly so the broker replays only what it still owns.
          logger.warn(
            s"Received DUP=1 delivery for previously acknowledged MQTT packet id=$packetId on topic [$topic]; recovering session",
          )
          ManualAckTracker.AdmissionAction.RecoverSession
        } else {
          ManualAckTracker.AdmissionAction.Process
        }
      } else if (inFlight) {
        logger.warn(
          s"Received fresh DUP=0 delivery for still-in-flight MQTT packet id=$packetId on topic [$topic]; recovering session",
        )
        ManualAckTracker.AdmissionAction.RecoverSession
      } else {
        ManualAckTracker.AdmissionAction.Process
      }
    }

  /**
   * Registers a tracked QoS 1 record in receive order.
   * Returns false if a non-compliant DUP=0 collision occurred and the caller must recover the session.
   */
  def registerDelivery(packetId: Int, qos: Int, isDup: Boolean, record: SourceRecord): Boolean =
    if (!isDup && inFlightByPacketId.containsKey(packetId)) {
      false
    } else {
      if (!isDup) {
        ackedPacketIds.clear(packetId)
      }
      val slot = new ManualAckTracker.DeliverySlot(packetId, qos, completed = false)
      inFlightByPacketId.put(packetId, slot)
      receiveOrder.addLast(slot)
      recordToSlot.put(record, slot)
      true
    }

  def completeWithoutRecord(packetId: Int, qos: Int, isDup: Boolean, emitAck: (Int, Int) => Boolean): Unit =
    if (qos > 0) {
      if (!isDup) {
        ackedPacketIds.clear(packetId)
      }
      val slot = new ManualAckTracker.DeliverySlot(packetId, qos, completed = true)
      inFlightByPacketId.put(packetId, slot)
      receiveOrder.addLast(slot)
      drainCompletedAcks(emitAck)
    }

  def acknowledge(record: SourceRecord, emitAck: (Int, Int) => Boolean): Unit = {
    val slot = recordToSlot.remove(record)
    if (slot != null) {
      slot.completed = true
      drainCompletedAcks(emitAck)
    }
  }

  def clear(): Unit = {
    inFlightByPacketId.clear()
    receiveOrder.clear()
    recordToSlot.clear()
    ackedPacketIds.clear()
  }

  private def drainCompletedAcks(emitAck: (Int, Int) => Boolean): Unit =
    while (!receiveOrder.isEmpty && receiveOrder.peekFirst().completed) {
      val slot = receiveOrder.pollFirst()
      inFlightByPacketId.remove(slot.messageId)
      if (slot.qos > 0 && emitAck(slot.messageId, slot.qos)) {
        ackedPacketIds.set(slot.messageId)
      }
    }
}

private[source] object ManualAckTracker {

  /**
   * Wraps a converter-produced SourceRecord with a connector-owned identity,
   * duplicated mutable headers, verbatim sourceOffset, and deliverySeq-based
   * equals()/hashCode() so transactional workers cannot coalesce identical
   * logical records and reusing converters cannot cross-ACK across deliveries.
   */
  def wrapDeliveryRecord(raw: SourceRecord, deliverySeq: AtomicLong): SourceRecord = {
    val seq           = deliverySeq.incrementAndGet()
    val clonedHeaders = Option(raw.headers()).map(_.duplicate()).orNull
    new TrackedSourceRecord(
      deliverySeq     = seq,
      sourcePartition = raw.sourcePartition(),
      sourceOffset    = raw.sourceOffset(),
      topic           = raw.topic(),
      kafkaPartition  = raw.kafkaPartition(),
      keySchema       = raw.keySchema(),
      key             = raw.key(),
      valueSchema     = raw.valueSchema(),
      value           = raw.value(),
      timestamp       = raw.timestamp(),
      headers         = clonedHeaders,
    )
  }

  final class TrackedSourceRecord(
    val deliverySeq: Long,
    sourcePartition: util.Map[String, _],
    sourceOffset:    util.Map[String, _],
    topic:           String,
    kafkaPartition:  Integer,
    keySchema:       Schema,
    key:             AnyRef,
    valueSchema:     Schema,
    value:           AnyRef,
    timestamp:       java.lang.Long,
    headers:         java.lang.Iterable[Header],
  ) extends SourceRecord(
        sourcePartition,
        sourceOffset,
        topic,
        kafkaPartition,
        keySchema,
        key,
        valueSchema,
        value,
        timestamp,
        headers,
      ) {
    override def equals(o: Any): Boolean = o match {
      case other: TrackedSourceRecord => this.deliverySeq == other.deliverySeq
      case _ => false
    }

    override def hashCode(): Int = java.lang.Long.hashCode(deliverySeq)
  }

  sealed trait AdmissionAction
  object AdmissionAction {
    case object Process        extends AdmissionAction
    case object Ignore         extends AdmissionAction
    case object RecoverSession extends AdmissionAction
  }

  final class DeliverySlot(
    val messageId: Int,
    val qos:       Int,
    var completed: Boolean = false,
  )
}
