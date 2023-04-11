package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}

import scala.concurrent.Future

trait IndexHandler{

  def getIndexName(): String

  def indexBatchAsync(nodes: Iterator[StoredNodeWithProperty], forExactlySearch:Boolean): Future[Boolean]

  def indexNode(node: StoredNodeWithProperty, forExactlySearch: Boolean)

  def search(terms: Map[String, String]): Iterator[StoredNodeWithProperty]

  def open(index: Index, nodeStore: NodeStoreSPI): IndexHandler

  def close()

  def destroy()
}
