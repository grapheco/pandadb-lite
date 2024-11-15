package org.grapheco.pandadb.util

import java.util.concurrent.{ExecutorService, Executors, ScheduledExecutorService, ThreadFactory}
import scala.concurrent.ExecutionContext

object ThreadPoolProvider {

  // Create a designated priority ThreadFactory
  private def createThreadFactory(priority: Int): ThreadFactory = new ThreadFactory {
    override def newThread(r: Runnable): Thread = {
      val thread = new Thread(r)
      thread.setPriority(priority)
      thread
    }
  }

  //Create a single process pool with specified priority
  def singleThreadHighPriorityContext: ExecutorService = {
    val executor: ExecutorService = Executors.newSingleThreadExecutor(createThreadFactory(Thread.MAX_PRIORITY))
    executor
  }

  def singleThreadLowPriorityContext: ExecutorService = {
    val executor: ExecutorService = Executors.newSingleThreadExecutor(createThreadFactory(Thread.MIN_PRIORITY))
    executor
  }

  // Create a fixed size thread pool with specified priority
  def fixedThreadPoolContext(size: Int, priority: Int = Thread.NORM_PRIORITY): ScheduledExecutorService = {
    val executor: ScheduledExecutorService = Executors.newScheduledThreadPool(size, createThreadFactory(priority))
    executor
  }

  // Create a cacheable thread pool with specified priority
  def cachedThreadPoolContext(priority: Int = Thread.NORM_PRIORITY): ExecutorService = {
    val executor: ExecutorService = Executors.newCachedThreadPool(createThreadFactory(priority))
    executor
  }

  // Create a scheduled task thread pool with specified priority
  def scheduledThreadExecutorService(size: Int, priority: Int = Thread.NORM_PRIORITY): ScheduledExecutorService = {
    val executor: ScheduledExecutorService = Executors.newScheduledThreadPool(size, createThreadFactory(priority))
    executor
  }

  def getExecutionContext(executor: ScheduledExecutorService): ExecutionContext = {
    ExecutionContext.fromExecutor(executor)
  }

  // Provide a global default ExecutionContext
  def defaultContext: ExecutionContext = ExecutionContext.global
}

