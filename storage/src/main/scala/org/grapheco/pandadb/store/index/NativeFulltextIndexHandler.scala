package org.grapheco.pandadb.store.index

import java.nio.file.Paths
import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Document, Field, TextField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig}
import org.apache.lucene.queryparser.classic.MultiFieldQueryParser
import org.apache.lucene.search.{IndexSearcher, Query}
import org.apache.lucene.store.FSDirectory
import org.grapheco.lynx.types.LynxValue
import org.grapheco.lynx.types.structural.LynxPropertyKey
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}

class NativeFulltextIndexHandler extends IndexHandler {

  private val commitInterval: Int = 1000
  private val isRealtime = commitInterval == 0
  private var dir: FSDirectory = null
  private var analyzer: StandardAnalyzer = null
  private var writer: IndexWriter = null
  private var reader: DirectoryReader = null
  private var searcher: IndexSearcher = null
  private var nodeStore: NodeStoreSPI = null

  override def open(index: Index, _nodeStore: NodeStoreSPI): IndexHandler = {
    dir = FSDirectory.open(Paths.get(s"${nodeStore.getDBPath}/${index.name}"))
    analyzer = new StandardAnalyzer()
    val writerConfig = new IndexWriterConfig(analyzer)
    writerConfig.setRAMBufferSizeMB(1024)
    writerConfig.setMaxBufferedDocs(10240)
    writer = new IndexWriter(dir, writerConfig)
    reader = DirectoryReader.open(writer)
    searcher = new IndexSearcher(reader)
    nodeStore = _nodeStore
    this
  }

  override def close(): Unit = {
    reader.close()
    writer.close()
    analyzer.close()
    dir.close()
  }

  private def getNodeByDocId(docId: Int): StoredNodeWithProperty = {
    val nodeId: Long = searcher.doc(docId).get("id").toLong
    nodeStore.getNodeById(nodeId).get
  }

  private val commiteTask = new java.util.TimerTask {def run() = {
    if (writer.hasUncommittedChanges) {
      writer.commit()
      val newReader = DirectoryReader.openIfChanged(reader)
      reader.close()
      reader = newReader
      searcher = new IndexSearcher(reader)
    }
  }}
  if (!isRealtime) {
    new java.util.Timer().schedule(commiteTask, 0, commitInterval)
    commiteTask.run()
  }

  private def createDocument(kv: Map[String, String]): Document = {
    val document = new Document()
    kv.foreach(
      f => document.add(new TextField(f._1, f._2, Field.Store.YES))
    )
    document
  }

  private def buildQuery(kv: Map[LynxPropertyKey, LynxValue]): Query = {
    new MultiFieldQueryParser(kv.keys.toArray.map(_.value), analyzer).
      parse(kv.values.toArray.mkString(" and "))
  }

  def write(kv: Map[String, String]): Unit = {
    writer.addDocument(createDocument(kv))
    if (isRealtime) {
      commiteTask.run()
    }
  }

  def delete(kv: Map[LynxPropertyKey, LynxValue]): Unit = {
    writer.deleteDocuments(buildQuery(kv))
    if (isRealtime) {
      commiteTask.run()
    }
  }

  private def deleteAll(): Unit = {
    writer.deleteAll()
    if (isRealtime) {
      commiteTask.run()
    }
  }

  override def search(terms: Map[LynxPropertyKey, LynxValue]): Iterator[StoredNodeWithProperty] = {
    val hits = searcher.search(buildQuery(terms), Int.MaxValue) //TODO allow all results
    hits.scoreDocs.map(d => { getNodeByDocId(d.doc)
    }).toIterator
  }

  //TODO remove dir
  override def destroy(): Unit = {
    deleteAll()
    close()
  }

}
