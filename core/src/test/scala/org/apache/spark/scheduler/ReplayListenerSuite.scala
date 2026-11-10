/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.scheduler

import java.io._
import java.nio.charset.StandardCharsets
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable.ArrayBuffer

import com.fasterxml.jackson.core.{JsonParseException, JsonProcessingException}
import com.fasterxml.jackson.databind.exc.MismatchedInputException
import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level
import org.scalatest.BeforeAndAfter

import org.apache.spark._
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.deploy.history.EventLogFileReader
import org.apache.spark.deploy.history.EventLogTestHelper._
import org.apache.spark.internal.config.{ConfigEntry, History}
import org.apache.spark.io.{CompressionCodec, LZ4CompressionCodec}
import org.apache.spark.util.{JsonProtocol, JsonProtocolSuite, ThreadUtils, Utils}

/**
 * Test whether ReplayListenerBus replays events from logs correctly.
 */
class ReplayListenerSuite extends SparkFunSuite with BeforeAndAfter with LocalSparkContext {
  private val fileSystem = Utils.getHadoopFileSystem("/",
    SparkHadoopUtil.get.newConfiguration(new SparkConf()))
  private var testDir: File = _

  before {
    testDir = Utils.createTempDir()
  }

  after {
    Utils.deleteRecursively(testDir)
  }

  test("Parallel parsing configuration defaults and size units") {
    val conf = new SparkConf(false)
    assert(conf.get(History.EVENT_LOG_PARSER_THREADS) === 1)
    assert(conf.get(History.EVENT_LOG_PARSER_MAX_BATCH_LINES) === 256)
    assert(conf.get(History.EVENT_LOG_PARSER_MAX_BATCH_SIZE) === 512L * 1024)

    conf.set(History.EVENT_LOG_PARSER_THREADS, 2)
      .set(History.EVENT_LOG_PARSER_MAX_BATCH_LINES, 7)
      .set(History.EVENT_LOG_PARSER_MAX_BATCH_SIZE.key, "1m")
    assert(conf.get(History.EVENT_LOG_PARSER_THREADS) === 2)
    assert(conf.get(History.EVENT_LOG_PARSER_MAX_BATCH_LINES) === 7)
    assert(conf.get(History.EVENT_LOG_PARSER_MAX_BATCH_SIZE) === 1024L * 1024)
  }

  test("Parallel parsing configuration rejects non-positive limits") {
    val entries: Seq[ConfigEntry[_]] = Seq(History.EVENT_LOG_PARSER_THREADS,
      History.EVENT_LOG_PARSER_MAX_BATCH_LINES, History.EVENT_LOG_PARSER_MAX_BATCH_SIZE)
    for (entry <- entries; value <- Seq("0", "-1")) {
      val conf = new SparkConf(false).set(entry.key, value)
      intercept[IllegalArgumentException] {
        conf.get(entry)
      }
    }
  }

  test("Parallel JSON parsing uses four threads and delivers results in source order") {
    val pool = ThreadUtils.newDaemonFixedThreadPool(4, "parallel-replay-test")
    val started = new CountDownLatch(4)
    val lastCompleted = new CountDownLatch(1)
    val workerNames = ConcurrentHashMap.newKeySet[String]()
    val completed = new ConcurrentLinkedQueue[Int]()
    val parser = new ReplayListenerBus.OrderedEventParser(
      (0 until 12).iterator.map(i => (i.toString, i)), pool, 4, line => {
        val index = line.toInt
        workerNames.add(Thread.currentThread().getName)
        if (index < 4) {
          started.countDown()
          assert(started.await(5, TimeUnit.SECONDS))
        }
        if (index == 0) assert(lastCompleted.await(5, TimeUnit.SECONDS))
        val json = JsonProtocol.parseEventJson(line)
        completed.add(index)
        if (index == 3) lastCompleted.countDown()
        json
      }, maxBatchLines = 1)
    try {
      val results = parser.toVector
      assert(results.map(_._2) === (0 until 12))
      assert(results.map(_._1.json.get.asInt()) === (0 until 12))
      assert(workerNames.size() === 4)
      assert(completed.peek() != 0)
    } finally {
      lastCompleted.countDown()
      parser.close()
      pool.shutdownNow()
      assert(pool.awaitTermination(5, TimeUnit.SECONDS))
    }
  }

  test("Parallel JSON parsing bounds pending input by batch count and bytes") {
    val pool = ThreadUtils.newDaemonFixedThreadPool(4, "parallel-replay-test")
    val reads = new AtomicInteger()
    val parser = new ReplayListenerBus.OrderedEventParser(
      (0 until 10000).iterator.map { i =>
        reads.incrementAndGet()
        (" " * 31 + i.toString, i)
      }, pool, 4, JsonProtocol.parseEventJson, maxBatchLines = 1000, maxBatchBytes = 64)
    try {
      assert(parser.hasNext)
      assert(reads.get() <= 5)
      assert(parser.next()._2 === 0)
      assert(reads.get() <= 6)
    } finally {
      parser.close()
      pool.shutdownNow()
      assert(pool.awaitTermination(5, TimeUnit.SECONDS))
    }
  }

  test("Parallel JSON parsing bounds pending input by the configured line count") {
    val pool = ThreadUtils.newDaemonFixedThreadPool(4, "parallel-replay-test")
    val reads = new AtomicInteger()
    val parser = new ReplayListenerBus.OrderedEventParser(
      (0 until 10000).iterator.map { i =>
        reads.incrementAndGet()
        (i.toString, i)
      }, pool, 4, JsonProtocol.parseEventJson, maxBatchLines = 2, maxBatchBytes = 1024 * 1024)
    try {
      assert(parser.hasNext)
      assert(reads.get() === 8)
      assert(parser.next()._2 === 0)
      assert(reads.get() === 10)
    } finally {
      parser.close()
      pool.shutdownNow()
      assert(pool.awaitTermination(5, TimeUnit.SECONDS))
    }
  }

  gridTest("Replay with custom thread and batch limits preserves event order")(Seq(1, 2, 6)) {
      threads =>
    val bus = new ReplayListenerBus()
    val caller = Thread.currentThread()
    val observed = new ArrayBuffer[Long]()
    bus.addListener(new SparkListener {
      override def onApplicationEnd(event: SparkListenerApplicationEnd): Unit = {
        assert(Thread.currentThread() === caller)
        observed += event.time
      }
    })
    val times = (0L until 1000L)
    val lines = times.map { time =>
      JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(time))
    }
    bus.withParallelParsing(threads, maxBatchLines = 3, maxBatchBytes = 128) {
      assert(bus.replay(new ByteArrayInputStream(lines.mkString("\n")
        .getBytes(StandardCharsets.UTF_8)), "custom-parser-limits"))
    }
    assert(observed.toSeq === times)
  }

  test("Parallel JSON parsing preserves interruption while waiting for a thread") {
    val pool = ThreadUtils.newDaemonFixedThreadPool(4, "parallel-replay-test")
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val parser = new ReplayListenerBus.OrderedEventParser(
      Iterator(("1", 0)), pool, 4, line => {
        started.countDown()
        release.await()
        JsonProtocol.parseEventJson(line)
      })
    try {
      assert(parser.hasNext)
      assert(started.await(5, TimeUnit.SECONDS))
      Thread.currentThread().interrupt()
      intercept[InterruptedException] { parser.next() }
      assert(Thread.currentThread().isInterrupted)
    } finally {
      Thread.interrupted()
      release.countDown()
      parser.close()
      pool.shutdownNow()
      assert(pool.awaitTermination(5, TimeUnit.SECONDS))
    }
  }

  test("Parallel JSON parsing propagates fatal parsing thread errors without wrapping") {
    val pool = ThreadUtils.newDaemonFixedThreadPool(4, "parallel-replay-test")
    val failure = new LinkageError("injected worker failure")
    val parser = new ReplayListenerBus.OrderedEventParser(
      Iterator(("1", 0)), pool, 4, _ => throw failure)
    try {
      assert(intercept[LinkageError] { parser.next() } eq failure)
    } finally {
      parser.close()
      pool.shutdownNow()
      assert(pool.awaitTermination(5, TimeUnit.SECONDS))
    }
  }

  test("Parallel JSON parsing isolates a line larger than the batch byte budget") {
    val pool = ThreadUtils.newDaemonFixedThreadPool(4, "parallel-replay-test")
    val reads = new AtomicInteger()
    val lines = Seq("0", "\"" + "x" * 1000 + "\"", "2", "\"" + "y" * 1000 + "\"")
    val parser = new ReplayListenerBus.OrderedEventParser(
      lines.iterator.zipWithIndex.map { entry =>
        reads.incrementAndGet()
        entry
      },
      pool, 4, JsonProtocol.parseEventJson, maxBatchBytes = 64)
    try {
      assert(parser.hasNext)
      assert(reads.get() === 2)
      assert(parser.next()._2 === 0)
      assert(reads.get() === 2)
      assert(parser.next()._1.json.get.asText() === "x" * 1000)
      assert(reads.get() === 2)
      assert(parser.next()._2 === 2)
      assert(parser.next()._1.json.get.asText() === "y" * 1000)
      assert(!parser.hasNext)
    } finally {
      parser.close()
      pool.shutdownNow()
      assert(pool.awaitTermination(5, TimeUnit.SECONDS))
    }
  }

  test("Parallel replay preserves parse failures, truncation, unknown events and UTF-8 limits") {
    val start = JsonProtocol.sparkEventToJsonString(
      SparkListenerApplicationStart("parallel", Some("app"), 1L, "user", None))
    val end = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(2L))
    val unknown = """{"Event":"UnknownParallelReplayEvent"}"""
    val samples = Seq(
      s"$start\n$unknown\n$end\n",
      s"$start\n{broken\n$end\n",
      s"$start\n$end\n{broken",
      s"$start\n${"x" * 2000}\n$end\r\n",
      s"$start\n$end\n")
      .map(_.getBytes(StandardCharsets.UTF_8)) :+
      (s"$start\n".getBytes(StandardCharsets.UTF_8) ++ Array(0xff.toByte))

    for (bytes <- samples; truncated <- Seq(false, true)) {
      def run(threads: Int): (Either[Class[_], Boolean], Seq[String], Long) = {
        val bus = new ReplayListenerBus(1024)
        val listener = new EventBufferingListener
        bus.addListener(listener)
        val result: Either[Class[_], Boolean] = try {
          Right(bus.withParallelParsing(threads) {
            bus.replay(new ByteArrayInputStream(bytes), "parallel-errors", truncated)
          })
        } catch {
          case e: Exception => Left(e.getClass)
        }
        (result, listener.loggedEvents.toVector, bus.numSkippedLines)
      }
      assert(run(4) === run(1))
    }
  }

  test("Parallel replay delivers the valid prefix before a read failure") {
    val event = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(123L))
    val bytes = s"$event\n".getBytes(StandardCharsets.UTF_8)
    for (truncated <- Seq(false, true)) {
      val bus = new ReplayListenerBus()
      val listener = new EventBufferingListener
      bus.addListener(listener)
      val input = new ByteArrayInputStream(bytes) {
        override def read(b: Array[Byte], off: Int, len: Int): Int = {
          if (available() == 0) throw new EOFException("injected read failure")
          super.read(b, off, len)
        }
      }
      bus.withParallelParsing(4) {
        if (truncated) {
          assert(!bus.replay(input, "parallel-io", maybeTruncated = true))
        } else {
          intercept[EOFException] { bus.replay(input, "parallel-io") }
        }
      }
      assert(listener.loggedEvents.toSeq === Seq(event))
    }
  }

  test("Parallel replay keeps filters and listener callbacks on the calling thread") {
    val bus = new ReplayListenerBus()
    val caller = Thread.currentThread()
    var delivered = 0
    bus.addListener(new SparkFirehoseListener {
      override def onEvent(event: SparkListenerEvent): Unit = {
        assert(Thread.currentThread() === caller)
        delivered += 1
      }
    })
    val lines = (0 until 1000).map { i =>
      JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(i.toLong))
    }
    bus.withParallelParsing(4) {
      assert(bus.replay(new ByteArrayInputStream(lines.mkString("\n")
        .getBytes(StandardCharsets.UTF_8)), "parallel-callbacks"))
    }
    assert(delivered === 1000)
    delivered = 0
    bus.withParallelParsing(4) {
      assert(bus.replay(new ByteArrayInputStream(lines.mkString("\n")
        .getBytes(StandardCharsets.UTF_8)), "parallel-filter", eventsFilter = _ => {
        assert(Thread.currentThread() === caller)
        // A filter that observes listener state must retain the serial behavior.
        delivered < 1
      }))
    }
    assert(delivered === 1)
  }

  test("Parallel replay cancels parsing threads on halt and leaves the bus reusable") {
    val bus = new ReplayListenerBus()
    val listener = new SparkFirehoseListener {
      override def onEvent(event: SparkListenerEvent): Unit = throw new HaltReplayException()
    }
    bus.addListener(listener)
    val line = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1L))
    val bytes = Seq.fill(3000)(line).mkString("\n").getBytes(StandardCharsets.UTF_8)
    bus.withParallelParsing(4) {
      assert(!bus.replay(new ByteArrayInputStream(bytes), "parallel-halt"))
    }
    bus.removeListener(listener)
    val events = new EventBufferingListener
    bus.addListener(events)
    bus.withParallelParsing(4) {
      assert(bus.replay(new ByteArrayInputStream(bytes), "parallel-reuse"))
    }
    assert(events.loggedEvents.size === 3000)
  }

  for (rolling <- Seq(false, true)) {
    gridTest(s"Parallel replay preserves all events for rolling=$rolling")(
      Seq(None) ++ CompressionCodec.ALL_COMPRESSION_CODECS.map(Some(_))) { codec =>
      val conf = getLoggingConf(new Path(testDir.toURI), codec)
      val hadoopConf = SparkHadoopUtil.get.newConfiguration(conf)
      val events = Seq[SparkListenerEvent](
        SparkListenerApplicationStart("parallel", Some("app"), 1L, "user", None)) ++
        (0 until 1100).map(i => SparkListenerJobEnd(i, i.toLong, JobSucceeded)) ++
        Seq(SparkListenerApplicationEnd(2000L))
      val files = if (rolling) {
        writeEventsToRollingWriter(fileSystem, "parallel", testDir, conf, hadoopConf,
          events.grouped(400).toSeq: _*)
      } else {
        val path = writeEventLogFile(conf, hadoopConf, testDir, 0, events)
        Seq(fileSystem.getFileStatus(new Path(path)))
      }
      val bus = new ReplayListenerBus()
      val listener = new EventBufferingListener
      bus.addListener(listener)
      bus.withParallelParsing(4) {
        files.foreach { file =>
          Utils.tryWithResource(EventLogFileReader.openEventLog(file.getPath, fileSystem)) { in =>
            assert(bus.replay(in, file.getPath.toString))
          }
        }
      }
      assert(listener.loggedEvents.toVector === events.map(JsonProtocol.sparkEventToJsonString))
    }
  }

  test("Simple replay") {
    val logFilePath = getFilePath(testDir, "events.txt")
    val fstream = fileSystem.create(logFilePath)
    val fwriter = new OutputStreamWriter(fstream, StandardCharsets.UTF_8)
    val applicationStart = SparkListenerApplicationStart("Greatest App (N)ever", None,
      125L, "Mickey", None)
    val applicationEnd = SparkListenerApplicationEnd(1000L)
    Utils.tryWithResource(new PrintWriter(fwriter)) { writer =>
      // scalastyle:off println
      writer.println(JsonProtocol.sparkEventToJsonString(applicationStart))
      writer.println(JsonProtocol.sparkEventToJsonString(applicationEnd))
      // scalastyle:on println
    }

    val conf = getLoggingConf(logFilePath)
    val logData = fileSystem.open(logFilePath)
    val eventMonster = new EventBufferingListener
    try {
      val replayer = new ReplayListenerBus()
      replayer.addListener(eventMonster)
      replayer.replay(logData, logFilePath.toString)
    } finally {
      logData.close()
    }
    assert(eventMonster.loggedEvents.size === 2)
    assert(eventMonster.loggedEvents(0) === JsonProtocol.sparkEventToJsonString(applicationStart))
    assert(eventMonster.loggedEvents(1) === JsonProtocol.sparkEventToJsonString(applicationEnd))
  }

  test("Over-long event log lines are skipped instead of materialized") {
    val logFilePath = getFilePath(testDir, "events.txt")
    val fstream = fileSystem.create(logFilePath)
    val fwriter = new OutputStreamWriter(fstream, StandardCharsets.UTF_8)
    val applicationStart = SparkListenerApplicationStart("Greatest App (N)ever", None,
      125L, "Mickey", None)
    val applicationEnd = SparkListenerApplicationEnd(1000L)
    val maxLineLength = 8 * 1024
    val hugeLine = "x" * (maxLineLength + 1024)
    Utils.tryWithResource(new PrintWriter(fwriter)) { writer =>
      // scalastyle:off println
      writer.println(JsonProtocol.sparkEventToJsonString(applicationStart))
      writer.println(hugeLine)
      writer.println(JsonProtocol.sparkEventToJsonString(applicationEnd))
      // scalastyle:on println
    }

    val logData = fileSystem.open(logFilePath)
    val eventMonster = new EventBufferingListener
    val replayer = new ReplayListenerBus(maxLineLength = maxLineLength)
    try {
      replayer.addListener(eventMonster)
      assert(replayer.replay(logData, logFilePath.toString))
    } finally {
      logData.close()
    }
    assert(replayer.numSkippedLines === 1)
    assert(eventMonster.loggedEvents.size === 2)
    assert(eventMonster.loggedEvents(0) === JsonProtocol.sparkEventToJsonString(applicationStart))
    assert(eventMonster.loggedEvents(1) === JsonProtocol.sparkEventToJsonString(applicationEnd))
  }

  test("SPARK-59804: Replay line limit uses UTF-8 bytes") {
    val start = SparkListenerApplicationStart("x" * 6000, None, 125L, "user", None)
    val json = JsonProtocol.sparkEventToJsonString(start)
    assert(json.getBytes(StandardCharsets.UTF_8).length < 8 * 1024)
    val listener = new EventBufferingListener
    val conf = new SparkConf(false).set(History.EVENT_LOG_MAX_LINE_LENGTH.key, "8k")
    val bus = new ReplayListenerBus(ReplayListenerBus.maxLineLength(conf))
    bus.addListener(listener)
    val input = new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8))
    assert(bus.replay(input, "ascii"))
    assert(listener.loggedEvents.toSeq == Seq(json))
  }

  test("SPARK-59804: Replay line limit handles raw UTF-8 boundaries and line endings") {
    // scalastyle:off nonascii
    val suffixes = Seq("x", "\u00e9", "\u4e2d", "\ud83d\ude00")
    // scalastyle:on nonascii
    for {
      suffix <- suffixes
      padding <- Seq(8, 8190, 8191, 8192)
      ending <- Seq("\n", "\r\n", "")
      delta <- -3 to 2
    } {
      // Put the limit inside the final code point, and split UTF-8 sequences across read buffers.
      val line = "x" * padding + suffix
      val bytes = line.getBytes(StandardCharsets.UTF_8)
      val limit = bytes.length + delta
      val seen = new ArrayBuffer[String]
      val bus = new ReplayListenerBus(limit)
      val input = new ByteArrayInputStream((line + ending).getBytes(StandardCharsets.UTF_8))
      withClue(s"codePoint=${suffix.codePointAt(0)} padding=$padding " +
          s"ending=${ending.map(_.toInt).mkString(",")} delta=$delta: ") {
        // Observe raw lines before JSON parsing, without letting Jackson escape the test input.
        assert(bus.replay(input, "utf8", eventsFilter = line => {
          seen += line
          false
        }))
        assert(seen.toSeq == (if (delta >= 0) Seq(line) else Seq.empty))
      }
    }
  }

  test("SPARK-59804: Replay line buffer stops retaining oversized content") {
    for (limit <- Seq(0, 1, 8, 1024)) {
      val buffer = new ReplayListenerBus.BoundedLineBuffer(limit)
      val x = Array('x')
      for (_ <- 0 until 10000) {
        assert(buffer.appendUntilNewline(x, 0, 1) == 1)
        assert(buffer.length <= limit + 1)
      }
      assert(buffer.length == 0)
      assert(buffer.capacity == 0)
      assert(buffer.result().isEmpty)
    }
  }

  test("SPARK-59804: Replay retains a public no-argument constructor") {
    val bus = classOf[ReplayListenerBus].getConstructor().newInstance()
    assert(bus.effectiveMaxLineLength == ReplayListenerBus.DEFAULT_MAX_LINE_LENGTH)
  }

  test("SPARK-59804: Replay reports the physical location of skipped lines") {
    val end = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1000L))
    val input = new ByteArrayInputStream(
      Seq(end, "x" * 2048, end, "x" * 2048).mkString("\n")
        .getBytes(StandardCharsets.UTF_8))
    val appender = new LogAppender
    appender.setThreshold(Level.DEBUG)
    withLogAppender(appender, level = Some(Level.DEBUG)) {
      assert(new ReplayListenerBus(1024).replay(input, "skipped-lines"))
    }
    val warnings = appender.loggingEvents.filter(_.getLevel == Level.WARN)
    assert(warnings.size == 1)
    assert(warnings.head.getMessage.getFormattedMessage.contains("first skipped line: 2"))
    val debug = appender.loggingEvents.filter(_.getLevel == Level.DEBUG)
      .map(_.getMessage.getFormattedMessage)
    assert(debug.contains("Skipped event log line 2 in skipped-lines"))
    assert(debug.contains("Skipped event log line 4 in skipped-lines"))
  }

  test("SPARK-59804: Replay bounds malformed line diagnostics") {
    val line = """{"Event":"SparkListenerJobStart","Job ID":1,"Stage IDs":[],""" +
      """"Properties":{"bad":1},"padding":"""" + "x" * 10000 + "tail-marker\"}"
    val appender = new LogAppender
    withLogAppender(appender) {
      assert(!new ReplayListenerBus().replay(
        new ByteArrayInputStream(line.getBytes(StandardCharsets.UTF_8)), "semantic-error"))
    }
    val diagnostic = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
      .find(_.startsWith("Malformed line #1:")).get
    assert(diagnostic.contains(s"line length: ${line.length} characters"))
    assert(!diagnostic.contains("tail-marker"))
    assert(diagnostic.length < 1200)
  }

  test("SPARK-60158: Line buffer gives the same result for any split of a line") {
    val alphabet = Seq("x", "\r", 0x00e9.toChar.toString, 0x4e2d.toChar.toString,
      new String(Character.toChars(0x1f600)))
    val random = new scala.util.Random(60158)
    for (_ <- 0 until 2000) {
      val line = Seq.fill(random.nextInt(40))(alphabet(random.nextInt(alphabet.length))).mkString
      val limit = random.nextInt(80)
      // Reference: drop one trailing CR and keep the line if its UTF-8 length fits the limit.
      val content = if (line.endsWith("\r")) line.dropRight(1) else line
      val expected =
        if (content.getBytes(StandardCharsets.UTF_8).length <= limit) Some(content) else None
      // A '\n' and a following line after the end must not be consumed.
      val chars = (line + "\nnext").toCharArray
      val buffer = new ReplayListenerBus.BoundedLineBuffer(limit)
      var start = 0
      var newline = -1
      while (newline < 0) {
        val end = math.min(chars.length, start + random.nextInt(8))
        val i = buffer.appendUntilNewline(chars, start, end)
        assert(i >= start && i <= end)
        if (i < end) newline = i else start = end
      }
      withClue(s"line=${line.map(_.toInt).mkString(",")} limit=$limit: ") {
        assert(newline == line.length)
        assert(buffer.result() == expected)
        // The buffer is released once the line exceeds the limit plus the CR allowance.
        if (line.getBytes(StandardCharsets.UTF_8).length > limit + 1) {
          assert(buffer.capacity == 0)
        }
      }
    }
  }

  test("SPARK-60158: Replay splits lines across read buffers like a reference splitter") {
    val alphabet = Seq("x", "\r", 0x00e9.toChar.toString, 0x4e2d.toChar.toString,
      new String(Character.toChars(0x1f600)))
    val random = new scala.util.Random(60158)
    for (_ <- 0 until 50) {
      val lines = Seq.fill(random.nextInt(20)) {
        val length = if (random.nextInt(4) == 0) random.nextInt(20000) else random.nextInt(100)
        Seq.fill(length)(alphabet(random.nextInt(alphabet.length))).mkString
      }
      val data = lines.mkString("\n") + (if (random.nextBoolean()) "\n" else "")
      val bytes = data.getBytes(StandardCharsets.UTF_8)
      val limit = 1 + random.nextInt(30000)
      // Reference: split on '\n', drop one trailing CR, keep lines within the byte limit.
      val expected = (if (data.isEmpty) Seq.empty else data.split("\n", -1).toSeq)
        .dropRight(if (data.endsWith("\n")) 1 else 0)
        .map(line => if (line.endsWith("\r")) line.dropRight(1) else line)
        .filter(_.getBytes(StandardCharsets.UTF_8).length <= limit)
      // Full reads, and the short, uneven reads of codec streams.
      val maxRead = Seq(1, 3, 64, 8192)(random.nextInt(4))
      for (input <- Seq(new ByteArrayInputStream(bytes),
          new ShortReadInputStream(bytes, random, maxRead))) {
        val seen = new ArrayBuffer[String]
        assert(new ReplayListenerBus(limit).replay(input, "reference", eventsFilter = line => {
          seen += line
          false
        }))
        assert(seen.toSeq == expected, s"limit=$limit input=${input.getClass.getSimpleName}")
      }
    }
  }

  test("SPARK-60158: Replay reports physical line numbers for lines spanning read buffers") {
    val end = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1000L))
    // Line 2 is skipped and spans several read buffers; line 4 is malformed.
    val bytes = (end + "\n" + "x" * 20000 + "\n" + end + "\n{}\n")
      .getBytes(StandardCharsets.UTF_8)
    val random = new scala.util.Random(60158)
    for (input <- Seq(new ByteArrayInputStream(bytes), new ShortReadInputStream(bytes, random, 1),
        new ShortReadInputStream(bytes, random, 100))) {
      val appender = new LogAppender
      withLogAppender(appender) {
        assert(!new ReplayListenerBus(1024).replay(input, "spanning"))
      }
      val messages = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
      withClue(s"input=${input.getClass.getSimpleName}: ") {
        assert(messages.exists(_.contains("in spanning; first skipped line: 2")), messages)
        assert(messages.exists(_.startsWith("Malformed line #4: {}")), messages)
      }
    }
  }

  test("SPARK-59804: Replay line limit defaults and maximum supported configuration") {
    val conf = new SparkConf(false)
    assert(conf.get(History.EVENT_LOG_MAX_LINE_LENGTH) == 256L * 1024 * 1024)
    assert(ReplayListenerBus.maxLineLength(conf) == ReplayListenerBus.DEFAULT_MAX_LINE_LENGTH)
    for (value <- Seq("0", "-1", "512m", "536870913", "576m", "600m", "1g",
        "2147483647", "3g")) {
      conf.set(History.EVENT_LOG_MAX_LINE_LENGTH.key, value)
      assert(ReplayListenerBus.maxLineLength(conf) == ReplayListenerBus.MAX_LINE_LENGTH)
    }
  }

  test("SPARK-59804: Replay constructor normalizes the effective line limit") {
    val maximum = ReplayListenerBus.MAX_LINE_LENGTH
    for (limit <- Seq(Int.MinValue, -1, 0, maximum, maximum + 1, Int.MaxValue)) {
      val bus = new ReplayListenerBus(limit)
      assert(bus.effectiveMaxLineLength == maximum)
      val listener = new EventBufferingListener
      bus.addListener(listener)
      val json = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1000L))
      assert(bus.replay(new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)),
        "normalized"))
      assert(listener.loggedEvents.toSeq == Seq(json))
    }
    for (limit <- Seq(1, 8192, ReplayListenerBus.DEFAULT_MAX_LINE_LENGTH, maximum - 1)) {
      assert(new ReplayListenerBus(limit).effectiveMaxLineLength == limit)
      val conf = new SparkConf(false).set(History.EVENT_LOG_MAX_LINE_LENGTH, limit.toLong)
      assert(ReplayListenerBus.maxLineLength(conf) == limit)
    }
    assert(new ReplayListenerBus().effectiveMaxLineLength ==
      ReplayListenerBus.DEFAULT_MAX_LINE_LENGTH)
  }

  test("SPARK-59804: Replay preserves physical line numbers after skipping long lines") {
    val end = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1000L))
    val appender = new LogAppender
    val bus = new ReplayListenerBus(1024)
    val input = new ByteArrayInputStream(
      (end + "\n" + "x" * 2048 + "\n" + "x" * 2048 + "\n{}\n")
        .getBytes(StandardCharsets.UTF_8))
    withLogAppender(appender) {
      assert(!bus.replay(input, "line-numbers"))
    }
    assert(appender.loggingEvents.exists(_.getMessage.getFormattedMessage
      .contains("Malformed line #4: {}")))
  }

  test("SPARK-59804: Replay logs physical line numbers before rethrowing JSON errors") {
    val end = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1000L))
    val mappingError =
      """{"Event":"org.apache.spark.util.TestListenerEvent","foo":"x","bar":[]}"""
    for ((malformed, errorClass) <- Seq(
        ("{bad", classOf[JsonParseException]),
        (mappingError, classOf[MismatchedInputException]))) {
      val appender = new LogAppender
      val bus = new ReplayListenerBus(1024)
      val input = new ByteArrayInputStream(
        Seq(end, "x" * 2048, "x" * 2048, malformed, end).mkString("\n")
          .getBytes(StandardCharsets.UTF_8))
      withLogAppender(appender) {
        val error = intercept[JsonProcessingException] {
          bus.replay(input, "json-errors", maybeTruncated = true)
        }
        assert(errorClass.isInstance(error))
      }
      val diagnostics = appender.loggingEvents.filter(_.getMessage.getFormattedMessage
        .contains("Exception parsing Spark event log: json-errors at line 4"))
      assert(diagnostics.size == 1)
      assert(diagnostics.head.getThrown == null)
    }
  }

  test("SPARK-59804: Replay propagates stream IO errors without reporting a stale parse line") {
    val error = new IOException("read failure")
    val end = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1000L))
    val input = new ByteArrayInputStream((end + "\n").getBytes(StandardCharsets.UTF_8)) {
      override def read(bytes: Array[Byte], offset: Int, length: Int): Int = {
        if (available() == 0) throw error
        super.read(bytes, offset, length)
      }
    }
    val bus = new ReplayListenerBus()
    val listener = new EventBufferingListener
    bus.addListener(listener)
    val appender = new LogAppender
    withLogAppender(appender) {
      assert(intercept[IOException] {
        bus.replay(input, "read-error")
      } eq error)
    }
    assert(listener.loggedEvents.toSeq == Seq(end))
    assert(!appender.loggingEvents.exists(_.getMessage.getFormattedMessage
      .contains("Exception parsing Spark event log")))
  }

  test("SPARK-59804: Replay preserves line numbers for truncated logs and filtered iterators") {
    val end = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1000L))
    val truncated = "{\"Event\":"
    val appender = new LogAppender
    val bus = new ReplayListenerBus(1024)
    val input = new ByteArrayInputStream(
      ("x" * 2048 + "\n" + end + "\n" + truncated).getBytes(StandardCharsets.UTF_8))
    withLogAppender(appender) {
      assert(bus.replay(input, "truncated", maybeTruncated = true,
        eventsFilter = _ != end))
      assert(bus.replay(Iterator(end, end, truncated), "iterator", maybeTruncated = true,
        eventsFilter = _ != end))
    }
    val warnings = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
      .filter(_.contains("Got JsonParseException"))
    assert(warnings.size == 2)
    assert(warnings.forall(_.contains("at line 3,")))
  }

  test("Replay from an offset reports where line numbers start") {
    val end = JsonProtocol.sparkEventToJsonString(SparkListenerApplicationEnd(1000L))
    def replay(data: String, startOffset: Long, maybeTruncated: Boolean): Seq[String] = {
      val appender = new LogAppender
      withLogAppender(appender) {
        new ReplayListenerBus(1024).replayFromOffset(
          new ByteArrayInputStream(data.getBytes(StandardCharsets.UTF_8)), "offset",
          startOffset, maybeTruncated, ReplayListenerBus.SELECT_ALL_FILTER)
      }
      appender.loggingEvents.map(_.getMessage.getFormattedMessage).toSeq
    }
    val origin = " (lines counted from uncompressed byte offset 42)"
    val malformed = replay(end + "\n" + "x" * 2048 + "\n{}\n", 42L, maybeTruncated = false)
    assert(malformed.exists(_.contains("first skipped line: 2" + origin)), malformed)
    assert(malformed.exists(_.startsWith("Malformed line #3" + origin + ": {}")), malformed)
    val truncated = replay(end + "\n{\"Event\":", 42L, maybeTruncated = true)
    assert(truncated.exists(_.contains("offset at line 2" + origin + ", the file might not")),
      truncated)
    // Without an offset, the diagnostics are unchanged.
    val unlabeled = replay(end + "\n{}\n", 0L, maybeTruncated = false)
    assert(unlabeled.exists(_.startsWith("Malformed line #2: {}")), unlabeled)
    assert(!unlabeled.exists(_.contains("lines counted from")), unlabeled)
  }

  test("SPARK-59804: Replay still rejects malformed UTF-8 in skipped lines") {
    val bytes = Array.fill[Byte](20 * 1024)('x'.toByte) ++ Array(0xff.toByte, '\n'.toByte)
    val bus = new ReplayListenerBus(1024)
    intercept[java.nio.charset.MalformedInputException] {
      bus.replay(new ByteArrayInputStream(bytes), "invalid-utf8")
    }
  }

  /**
   * Test replaying compressed spark history file that internally throws an EOFException.  To
   * avoid sensitivity to the compression specifics the test forces an EOFException to occur
   * while reading bytes from the underlying stream (such as observed in actual history files
   * in some cases) and forces specific failure handling.  This validates correctness in both
   * cases when maybeTruncated is true or false.
   */
  test("Replay compressed inprogress log file succeeding on partial read") {
    val buffered = new ByteArrayOutputStream
    val codec = new LZ4CompressionCodec(new SparkConf())
    val compstream = codec.compressedContinuousOutputStream(buffered)
    val cwriter = new OutputStreamWriter(compstream, StandardCharsets.UTF_8)
    Utils.tryWithResource(new PrintWriter(cwriter)) { writer =>

      val applicationStart = SparkListenerApplicationStart("AppStarts", None,
        125L, "Mickey", None)
      val applicationEnd = SparkListenerApplicationEnd(1000L)

      // scalastyle:off println
      writer.println(JsonProtocol.sparkEventToJsonString(applicationStart))
      writer.println(JsonProtocol.sparkEventToJsonString(applicationEnd))
      // scalastyle:on println
    }

    val logFilePath = getFilePath(testDir, "events.lz4.inprogress")
    val bytes = buffered.toByteArray
    Utils.tryWithResource(fileSystem.create(logFilePath)) { fstream =>
      fstream.write(bytes, 0, buffered.size)
    }

    // Read the compressed .inprogress file and verify only first event was parsed.
    Seq(1, 4).foreach { threads =>
      val replayer = new ReplayListenerBus()
      val eventMonster = new EventBufferingListener
      replayer.addListener(eventMonster)
      replayer.withParallelParsing(threads) {
        // Verify the replay returns the events given the input may be truncated.
        val logData = EventLogFileReader.openEventLog(logFilePath, fileSystem)
        Utils.tryWithResource(new EarlyEOFInputStream(logData, buffered.size - 10)) { failing =>
          replayer.replay(failing, logFilePath.toString, true)
          assert(eventMonster.loggedEvents.size === 1)
          assert(failing.didFail)
        }

        // Verify the replay throws the EOF exception for a completed file.
        val logData2 = EventLogFileReader.openEventLog(logFilePath, fileSystem)
        Utils.tryWithResource(new EarlyEOFInputStream(logData2, buffered.size - 10)) { failing =>
          intercept[EOFException] {
            replayer.replay(failing, logFilePath.toString, false)
          }
        }
      }
    }
  }

  test("Replay incompatible event log") {
    val logFilePath = getFilePath(testDir, "incompatible.txt")
    val fstream = fileSystem.create(logFilePath)
    val fwriter = new OutputStreamWriter(fstream, StandardCharsets.UTF_8)
    val applicationStart = SparkListenerApplicationStart("Incompatible App", None,
      125L, "UserUsingIncompatibleVersion", None)
    val applicationEnd = SparkListenerApplicationEnd(1000L)
    Utils.tryWithResource(new PrintWriter(fwriter)) { writer =>
      // scalastyle:off println
      writer.println(JsonProtocol.sparkEventToJsonString(applicationStart))
      writer.println("""{"Event":"UnrecognizedEventOnlyForTest","Timestamp":1477593059313}""")
      writer.println(JsonProtocol.sparkEventToJsonString(applicationEnd))
      // scalastyle:on println
    }

    val conf = getLoggingConf(logFilePath)
    val logData = fileSystem.open(logFilePath)
    val eventMonster = new EventBufferingListener
    try {
      val replayer = new ReplayListenerBus()
      replayer.addListener(eventMonster)
      replayer.replay(logData, logFilePath.toString)
    } finally {
      logData.close()
    }
    assert(eventMonster.loggedEvents.size === 2)
    assert(eventMonster.loggedEvents(0) === JsonProtocol.sparkEventToJsonString(applicationStart))
    assert(eventMonster.loggedEvents(1) === JsonProtocol.sparkEventToJsonString(applicationEnd))
  }

  // This assumes the correctness of EventLoggingListener
  test("End-to-end replay") {
    testApplicationReplay()
  }

  // This assumes the correctness of EventLoggingListener
  test("End-to-end replay with compression") {
    CompressionCodec.ALL_COMPRESSION_CODECS.foreach { codec =>
      testApplicationReplay(Some(codec))
    }
  }


  /* ----------------- *
   * Actual test logic *
   * ----------------- */

  /**
   * Test end-to-end replaying of events.
   *
   * This test runs a few simple jobs with event logging enabled, and compares each emitted
   * event to the corresponding event replayed from the event logs. This test makes the
   * assumption that the event logging behavior is correct (tested in a separate suite).
   */
  private def testApplicationReplay(codecName: Option[String] = None): Unit = {
    val logDir = new File(testDir.getAbsolutePath, "test-replay")
    // Here, it creates `Path` from the URI instead of the absolute path for the explicit file
    // scheme so that the string representation of this `Path` has leading file scheme correctly.
    val logDirPath = new Path(logDir.toURI)
    fileSystem.mkdirs(logDirPath)

    val conf = getLoggingConf(logDirPath, codecName)
    sc = new SparkContext("local-cluster[2,1,1024]", "Test replay", conf)

    // Run a few jobs
    sc.parallelize(1 to 100, 1).count()
    sc.parallelize(1 to 100, 2).map(i => (i, i)).count()
    sc.parallelize(1 to 100, 3).map(i => (i, i)).groupByKey().count()
    sc.parallelize(1 to 100, 4).map(i => (i, i)).groupByKey().persist().count()
    sc.stop()

    // Prepare information needed for replay
    val applications = fileSystem.listStatus(logDirPath)
    assert(applications != null && applications.nonEmpty)
    val eventLog = applications.sortBy(_.getModificationTime).last
    assert(!eventLog.isDirectory)

    // Replay events
    val logData = EventLogFileReader.openEventLog(eventLog.getPath(), fileSystem)
    val eventMonster = new EventBufferingListener
    try {
      val replayer = new ReplayListenerBus()
      replayer.addListener(eventMonster)
      replayer.replay(logData, eventLog.getPath().toString)
    } finally {
      logData.close()
    }

    // Verify the same events are replayed in the same order
    assert(sc.eventLogger.isDefined)
    val originalEvents = sc.eventLogger.get.loggedEvents
      .map(JsonProtocol.sparkEventFromJson)
    val replayedEvents = eventMonster.loggedEvents
      .map(JsonProtocol.sparkEventFromJson)
    originalEvents.zip(replayedEvents).foreach { case (e1, e2) =>
      JsonProtocolSuite.assertEquals(e1, e1)
    }
  }

  private def getFilePath(dir: File, fileName: String): Path = {
    assert(dir.isDirectory)
    val path = new File(dir, fileName).getAbsolutePath
    new Path(path)
  }

  /**
   * A simple listener that buffers all the events it receives.
   */
  private class EventBufferingListener extends SparkFirehoseListener {

    private[scheduler] val loggedEvents = new ArrayBuffer[String]

    override def onEvent(event: SparkListenerEvent): Unit = {
      val eventJson = JsonProtocol.sparkEventToJsonString(event)
      loggedEvents += eventJson
    }
  }

  /*
   * This is a dummy input stream that wraps another input stream but ends prematurely when
   * reading at the specified position, throwing an EOFException.
   */
  /** Returns 1 to `maxRead` bytes per read and reports nothing available, like codec streams. */
  private class ShortReadInputStream(data: Array[Byte], random: scala.util.Random, maxRead: Int)
    extends InputStream {
    private var pos = 0

    override def read(): Int = {
      if (pos < data.length) {
        pos += 1
        data(pos - 1) & 0xFF
      } else {
        -1
      }
    }

    override def read(b: Array[Byte], off: Int, len: Int): Int = {
      if (len == 0) {
        0
      } else if (pos >= data.length) {
        -1
      } else {
        val n = math.min(math.min(len, 1 + random.nextInt(maxRead)), data.length - pos)
        System.arraycopy(data, pos, b, off, n)
        pos += n
        n
      }
    }

    override def available(): Int = 0
  }

  private class EarlyEOFInputStream(in: InputStream, failAtPos: Int) extends InputStream {
    private val countDown = new AtomicInteger(failAtPos)

    def didFail: Boolean = countDown.get == 0

    @throws[IOException]
    override def read(): Int = {
      if (countDown.get == 0) {
        throw new EOFException("Stream ended prematurely")
      }
      countDown.decrementAndGet()
      in.read()
    }

    override def close(): Unit = in.close()
  }
}
