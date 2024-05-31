package org.grapheco.pandadb.store.transaction

/**
 * @Author renhao
 * @Description:
 * @Data 2024/5/28 17:06
 * @Modified By:
 */

trait InternalTransactionStore {

  def beginTransaction(): InternalTransaction

  def close(): Unit
}