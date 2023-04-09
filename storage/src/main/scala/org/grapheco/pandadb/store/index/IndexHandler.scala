package org.grapheco.pandadb.store.index

import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.structural.LynxPropertyKey
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}

trait IndexHandler{
  def search(terms: Map[LynxPropertyKey, LynxValue]): Iterator[StoredNodeWithProperty]

  def open(index: Index, nodeStore: NodeStoreSPI): IndexHandler

  def close()

  def destroy()
}
