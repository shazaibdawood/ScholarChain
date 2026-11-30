package edu.uic.scholarchain.storage

import java.io.ByteArrayOutputStream
import java.net.http.HttpResponse
import java.nio.ByteBuffer
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Flow
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*

/** Bounded response-body consumer. It checks each received chunk before copying it into memory. */
final class LimitedHttpBodySubscriber(maxBytes: Long)
    extends HttpResponse.BodySubscriber[Array[Byte]] {
  require(maxBytes > 0 && maxBytes <= Int.MaxValue)
  private val completion = new CompletableFuture[Array[Byte]]()
  private val subscription = new AtomicReference[Flow.Subscription]()
  private val output = new ByteArrayOutputStream()
  private var received = 0L
  private var cancelled = false

  def getBody: CompletableFuture[Array[Byte]] = completion
  def onSubscribe(value: Flow.Subscription): Unit = {
    if (!subscription.compareAndSet(null, value)) value.cancel()
    else if (synchronized(cancelled)) value.cancel()
    else value.request(1L)
  }
  def onNext(buffers: java.util.List[ByteBuffer]): Unit = synchronized {
    if (!cancelled && !completion.isDone) {
      val chunkSize = buffers.asScala.iterator.map(_.remaining().toLong).sum
      if (chunkSize > maxBytes - received) {
        cancelled = true
        Option(subscription.get()).foreach(_.cancel())
        completion.completeExceptionally(
          StorageFailure("ResponseTooLarge", "HTTP response body exceeded its byte limit", false)
        )
      } else {
        buffers.asScala.foreach { buffer =>
          val chunk = new Array[Byte](buffer.remaining())
          buffer.get(chunk)
          output.write(chunk)
        }
        received += chunkSize
        Option(subscription.get()).foreach(_.request(1L))
      }
    }
  }
  def onError(error: Throwable): Unit = synchronized {
    if (!completion.isDone) completion.completeExceptionally(error)
  }
  def onComplete(): Unit = synchronized {
    if (!cancelled && !completion.isDone) completion.complete(output.toByteArray)
  }
  def cancel(): Unit = synchronized {
    cancelled = true
    Option(subscription.get()).foreach(_.cancel())
    completion.cancel(true)
  }
}
