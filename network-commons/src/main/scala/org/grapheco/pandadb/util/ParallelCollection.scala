package org.grapheco.pandadb.util

import scala.concurrent.{Future, ExecutionContext}
import scala.concurrent._
import scala.concurrent.duration.Duration

object ParallelCollection {

  private val executors = ThreadPoolProvider.cachedThreadPoolContext()
  def parallelMap[A, B](collection: Seq[A])(func: A => B)(implicit executionContext: ExecutionContext = ExecutionContext.fromExecutor(executors)): Seq[B] = {
    val seq = try {
      val futures = collection.map(item => Future {
        func(item)
      })
      Await.result(Future.sequence(futures), Duration.Inf)
    }
    seq
  }
}
