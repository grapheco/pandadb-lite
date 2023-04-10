package org.grapheco.pandadb.store.index

import java.nio.file.Paths
import org.apache.commons.io.FileUtils
import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Document, Field, StringField, TextField}
import org.apache.lucene.index.{DirectoryReader, IndexWriter, IndexWriterConfig, Term}
import org.apache.lucene.search.{BooleanClause, BooleanQuery, IndexSearcher, Query, Sort, TermQuery}
import org.apache.lucene.store.FSDirectory
import org.grapheco.pandadb.store.node.{NodeStoreSPI, StoredNodeWithProperty}
import org.grapheco.pandadb.util.Logging

import java.io.File
import scala.concurrent.Future
import scala.concurrent.ExecutionContext.Implicits.global

class NativeFulltextIndexHandler extends IndexHandler with Logging{

  private val commitInterval: Int = 0
  private val isRealtime = commitInterval == 0
  private var fileDir: File = _
  private var dir: FSDirectory = null
  private var analyzer: StandardAnalyzer = null
  private var writer: IndexWriter = null
  private var reader: DirectoryReader = null
  private var searcher: IndexSearcher = null
  private var nodeStore: NodeStoreSPI = null
  private var index: Index = null

  override def open(_index: Index, _nodeStore: NodeStoreSPI): IndexHandler = {
    nodeStore = _nodeStore
    index = _index
    val path = s"${nodeStore.getDBPath}/${index.name}"
    fileDir = new File(path)
    dir = FSDirectory.open(Paths.get(path))
    analyzer = new StandardAnalyzer()
    val writerConfig = new IndexWriterConfig(analyzer)
    writerConfig.setRAMBufferSizeMB(1024)
    writerConfig.setMaxBufferedDocs(10240)
    writer = new IndexWriter(dir, writerConfig)
    reader = DirectoryReader.open(writer)
    searcher = new IndexSearcher(reader)
    this
  }

  override def close(): Unit = {
    reader.close()
    writer.close()
    analyzer.close()
    dir.close()
  }

  override def indexBatchAsync(nodes: Iterator[StoredNodeWithProperty]): Future[Boolean] = Future {
    nodes.map { node => {
      (node.id, node.properties.filter(kv => index.propertyIds.contains(kv._1)))
    }
    }.filter(_._2.nonEmpty).foreach { node => {
      val document = new Document()
      document.add(new StringField("_ID", node._1.toString, Field.Store.YES))
      node._2.foreach {
        f => document.add(new StringField(f._1.toString, f._2.asInstanceOf[String], Field.Store.NO))
      }
      writer.addDocument(document)
    }
    }
    commiteTask.run()
    true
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

  private def buildQuery(kv: Map[Int, String]): Query = {
    val finalQuery = new BooleanQuery.Builder()
    kv.map{ fv =>
      finalQuery.add(new TermQuery(new Term(fv._1.toString, fv._2)), BooleanClause.Occur.MUST)
    }
    finalQuery.build()
  }

  def write(kv: Map[String, String]): Unit = {
    writer.addDocument(createDocument(kv))
    if (isRealtime) {
      commiteTask.run()
    }
  }

  def delete(kv: Map[Int, String]): Unit = {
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


  private def getNodeByDocId(docId: Int): StoredNodeWithProperty = {
    val nodeId: Long = searcher.doc(docId).get("_ID").toLong
    nodeStore.getNodeById(nodeId).get
  }

  override def search(terms: Map[Int, String]): Iterator[StoredNodeWithProperty] = {
    val docs = searcher.search(buildQuery(terms), Int.MaxValue, Sort.INDEXORDER)
    logger.debug(s"searching ${buildQuery(terms)}, ${docs.totalHits}")
    docs.scoreDocs.map(d => {
      getNodeByDocId(d.doc)
    }).toIterator
  }

  override def destroy(): Unit = {
    deleteAll()
    close()
    if (fileDir.exists()) FileUtils .deleteDirectory(fileDir)
  }

}