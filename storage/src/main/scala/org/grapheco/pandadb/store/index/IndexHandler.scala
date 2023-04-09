package org.grapheco.pandadb.store.index

import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}

import scala.concurrent.Future

trait IndexHandler{
  def indexBatchAync(nodes: Iterator[StoredNodeWithProperty]): Future[Boolean]

  def search(terms: Map[Int, String]): Iterator[StoredNodeWithProperty]

  def open(index: Index, nodeStore: NodeStoreSPI): IndexHandler

  def close()

  def destroy()
}
