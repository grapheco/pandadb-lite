package org.grapheco.pandadb.store.transaction

import org.rocksdb.{ReadOptions, WriteOptions}

/**
 * @Author renhao
 * @Description:
 * @Data 2024/9/13 16:48
 * @Modified By:
 */
object IsolationLevel extends Enumeration{
  type IsolationLevel = Value
  val ReadCommitted, RepeatableRead = Value
}

case class TransactionConfig(
                              isolationLevel: IsolationLevel.Value,
                              lockTimeout: Long,
                              writeOption: WriteOptions,
                              readOptions: ReadOptions
                            )

object TransactionConfig {
  class Builder {
    private var isolationLevel: IsolationLevel.Value = IsolationLevel.ReadCommitted
    private var lockTimeout: Long = 1000*60*60 //Default transaction timeout of one hour
    private val readOption: ReadOptions = new ReadOptions()
    private val writeOption: WriteOptions = new WriteOptions()

    def setIsolationLevel(level: IsolationLevel.Value): Builder = {
      this.isolationLevel = level
      this
    }

    def setLockTimeout(timeout: Long): Builder = {
      this.lockTimeout = timeout
      this
    }

    def getReadOptions(): ReadOptions = readOption
    def getWriteOptions(): WriteOptions = writeOption


    def build(): TransactionConfig = {
      TransactionConfig(
        isolationLevel = this.isolationLevel,
        lockTimeout = this.lockTimeout,
        writeOption: WriteOptions,
          readOption: ReadOptions
      )
    }
  }

  def builder(): Builder = new Builder()
}
