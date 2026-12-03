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

import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.ServerSocket
import java.net.Socket
import java.nio.charset.StandardCharsets
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import scala.annotation.tailrec
import scala.util.Try

private[source] final class LoopbackMqttBroker(
  onConnect: LoopbackMqttConnection => Unit = _ => (),
  onSubscribe: (LoopbackMqttConnection, Int, Seq[(String, Int)]) => Unit =
    (c, id, f) => c.sendSubAck(id, Array.fill(f.size)(1)),
  onPubAck:       (LoopbackMqttConnection, Int) => Unit = (_, _) => (),
  sessionPresent: Int => Boolean                        = _ => false,
) extends AutoCloseable {
  private val serverSocket      = new ServerSocket(0)
  @volatile private var running = true
  private val connections       = new CopyOnWriteArrayList[LoopbackMqttConnection]()
  private val connectCounter    = new AtomicInteger(0)

  val uri: String = s"tcp://127.0.0.1:${serverSocket.getLocalPort}"

  def connectionCount: Int = connectCounter.get()

  private val acceptThread = new Thread(
    () =>
      while (running && !serverSocket.isClosed) {
        try {
          val socket  = serverSocket.accept()
          val connNum = connectCounter.incrementAndGet()
          val conn = new LoopbackMqttConnection(
            socket,
            connNum,
            sessionPresent(connNum),
            onConnect,
            onSubscribe,
            onPubAck,
          )
          connections.add(conn)
          conn.start()
        } catch {
          case _: Exception if !running =>
        }
      },
    s"loopback-mqtt-accept-${serverSocket.getLocalPort}",
  )
  acceptThread.setDaemon(true)
  acceptThread.start()

  override def close(): Unit = {
    running = false
    val _ = Try(serverSocket.close())
    connections.forEach { c =>
      val _ = Try(c.close())
    }
  }
}

private[source] final class LoopbackMqttConnection(
  socket:         Socket,
  val connNumber: Int,
  sessionPresent: Boolean,
  onConnect:      LoopbackMqttConnection => Unit,
  onSubscribe:    (LoopbackMqttConnection, Int, Seq[(String, Int)]) => Unit,
  onPubAck:       (LoopbackMqttConnection, Int) => Unit,
) extends AutoCloseable {
  private val in        = new DataInputStream(socket.getInputStream)
  private val out       = new DataOutputStream(socket.getOutputStream)
  private val writeLock = new AnyRef
  val receivedPubAcks   = new CopyOnWriteArrayList[Int]()

  private val readerThread = new Thread(
    () =>
      try {
        while (!socket.isClosed) {
          val header     = in.readUnsignedByte()
          val packetType = (header >> 4) & 0x0f
          val remLen     = readRemainingLength()
          val payload    = new Array[Byte](remLen)
          in.readFully(payload)

          packetType match {
            case 1 => // CONNECT
              sendConnAck(sessionPresent)
              onConnect(this)
            case 8 => // SUBSCRIBE
              val dis      = new DataInputStream(new java.io.ByteArrayInputStream(payload))
              val packetId = dis.readUnsignedShort()
              val filters  = scala.collection.mutable.ArrayBuffer.empty[(String, Int)]
              while (dis.available() > 0) {
                val len        = dis.readUnsignedShort()
                val topicBytes = new Array[Byte](len)
                dis.readFully(topicBytes)
                val qos = dis.readUnsignedByte()
                filters += ((new String(topicBytes, StandardCharsets.UTF_8), qos))
              }
              onSubscribe(this, packetId, filters.toSeq)
            case 4 => // PUBACK
              val packetId = ((payload(0) & 0xff) << 8) | (payload(1) & 0xff)
              receivedPubAcks.add(packetId)
              onPubAck(this, packetId)
            case 12 => // PINGREQ
              writePacket(0xd0, Array.emptyByteArray)
            case 14 => // DISCONNECT
              close()
            case _ =>
          }
        }
      } catch {
        case _: Exception =>
      },
    s"loopback-mqtt-conn-$connNumber",
  )
  readerThread.setDaemon(true)

  def start(): Unit = readerThread.start()

  def sendConnAck(sp: Boolean): Unit =
    writePacket(0x20, Array(if (sp) 1.toByte else 0.toByte, 0.toByte))

  def sendSubAck(packetId: Int, grantedQos: Array[Int]): Unit = {
    val body = new ByteArrayOutputStream()
    body.write((packetId >> 8) & 0xff)
    body.write(packetId & 0xff)
    grantedQos.foreach(q => body.write(q & 0xff))
    writePacket(0x90, body.toByteArray)
  }

  def sendPublish(topic: String, payload: Array[Byte], qos: Int, packetId: Int, dup: Boolean = false): Unit = {
    val flags      = (if (dup) 0x08 else 0x00) | ((qos & 0x03) << 1)
    val body       = new ByteArrayOutputStream()
    val topicBytes = topic.getBytes(StandardCharsets.UTF_8)
    body.write((topicBytes.length >> 8) & 0xff)
    body.write(topicBytes.length & 0xff)
    body.write(topicBytes)
    if (qos > 0) {
      body.write((packetId >> 8) & 0xff)
      body.write(packetId & 0xff)
    }
    body.write(payload)
    writePacket(0x30 | flags, body.toByteArray)
  }

  private def writePacket(header: Int, body: Array[Byte]): Unit =
    writeLock.synchronized {
      out.writeByte(header)
      writeRemainingLength(body.length)
      out.write(body)
      out.flush()
    }

  private def writeRemainingLength(length: Int): Unit = {
    var x = length
    do {
      var digit = x % 128
      x /= 128
      if (x > 0) digit |= 0x80
      out.writeByte(digit)
    } while (x > 0)
  }

  private def readRemainingLength(): Int = {
    @tailrec
    def loop(multiplier: Int, value: Int): Int = {
      val encoded = in.readUnsignedByte()
      val nextVal = value + (encoded & 127) * multiplier
      if ((encoded & 128) == 0) nextVal
      else loop(multiplier * 128, nextVal)
    }
    loop(1, 0)
  }

  override def close(): Unit = {
    val _ = Try(socket.close())
  }
}
