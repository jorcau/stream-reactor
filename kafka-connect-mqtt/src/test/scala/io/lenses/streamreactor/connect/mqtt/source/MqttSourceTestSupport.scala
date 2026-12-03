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
import io.lenses.streamreactor.connect.mqtt.config.MqttSourceSettings
import org.apache.kafka.connect.source.SourceRecord
import org.eclipse.paho.client.mqttv3.IMqttClient
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.scalatest.Assertions

import java.nio.charset.StandardCharsets
import java.util

private[source] trait MqttSourceTestSupport extends Assertions {

  protected def buildSettings(
    source:            String  = "/test/topic",
    target:            String  = "kafka_topic",
    qos:               Int     = 1,
    throwOnConversion: Boolean = true,
    processDuplicates: Boolean = false,
    manualAcks:        Boolean = false,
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
      manualAcks           = manualAcks,
    )

  protected def buildMessage(payload: String, id: Int, qos: Int, duplicate: Boolean = false): MqttMessage = {
    val msg = new MqttMessage(payload.getBytes(StandardCharsets.UTF_8))
    msg.setId(id)
    msg.setQos(qos)
    if (duplicate) {
      val method = classOf[MqttMessage].getDeclaredMethod("setDuplicate", classOf[Boolean])
      method.setAccessible(true)
      method.invoke(msg, Boolean.box(true))
    }
    msg
  }

  protected def newManager(
    client:        IMqttClient,
    settings:      MqttSourceSettings     = buildSettings(),
    convertersMap: Map[String, Converter] = Map("/test/topic" -> new BytesConverter),
  ): MqttManager =
    new MqttManager(
      _ => new MqttConnectOptions(),
      convertersMap,
      settings,
      (_, _) => client,
      initialReconnectDelayMs = 10L,
      subscribeTimeoutMs      = 300L,
    )

  protected def pollUntilCount(
    manager:       MqttManager,
    expectedCount: Int,
    timeoutMs:     Long = 5000L,
  ): util.LinkedList[SourceRecord] = {
    val collected = new util.LinkedList[SourceRecord]()
    val deadline  = System.currentTimeMillis() + timeoutMs
    while (collected.size() < expectedCount && System.currentTimeMillis() < deadline) {
      val _ = manager.getRecords(collected)
    }
    collected
  }

  protected def eventuallyThrows[T <: Throwable](body: => Unit, timeoutMs: Long = 5000L)(implicit mf: Manifest[T]): T = {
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
