package org.grapheco.pandadb.client.util

import java.util.concurrent.{CompletionStage, ExecutionException, Future}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/8/7 10:26
 * @Modified By:
 */
object Futures {

  def blockingGet[T](stage: CompletionStage[T], interruptHandler: Runnable): T = {
    val future: Future[T] = stage.toCompletableFuture
    var interrupted = false
    try {
      while (true) {
        try {
          return future.get()
        } catch {
          case e: InterruptedException =>
            interrupted = true
            safeRun(interruptHandler)
          case e: ExecutionException =>
            rethrowAsyncException(e)
        }
      }
      throw new IllegalStateException("Unreachable code")
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt()
      }
    }

  }

  def safeRun(runnable: Runnable): Unit = {
    try {
      runnable.run()
    } catch {
      case e: Exception =>
    }
  }

  def rethrowAsyncException(e: ExecutionException): Unit = {
    val cause = e.getCause
    cause match {
      case runtimeException: RuntimeException => throw runtimeException
      case error: Error => throw error
      case _ => throw new RuntimeException(cause)
    }
  }
}
