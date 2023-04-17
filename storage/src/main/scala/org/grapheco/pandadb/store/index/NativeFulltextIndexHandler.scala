package org.grapheco.pandadb.store.index

import java.nio.file.Paths
import org.apache.commons.io.FileUtils
import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Document, Field, StringField, TextField}
import org.apache.lucene.index.{IndexWriter, IndexWriterConfig, Term}
import org.apache.lucene.search.{BooleanClause, BooleanQuery, IndexSearcher, Query, SearcherManager, Sort, TermQuery, LRUQueryCache, QueryCachingPolicy}
import org.apache.lucene.store.FSDirectory
import org.grapheco.pandadb.store.node.StoredNodeWithProperty
import org.grapheco.pandadb.util.Logging

import java.io.File

class NativeFulltextIndexHandler extends IndexHandler with Logging{

  private var fileDir: File = _
  private var dir: FSDirectory = null
  private var analyzer: StandardAnalyzer = null
  private var writer: IndexWriter = null
  private var searcherManager: SearcherManager = null
  private var _index: Index = null

  override def open(index: Index, path: String): IndexHandler = this.synchronized {
    logger.debug(s"opening $index from $path")
    _index = index
    fileDir = new File(path)
    dir = FSDirectory.open(Paths.get(path))
    analyzer = new StandardAnalyzer()
    val writerConfig = new IndexWriterConfig(analyzer)
    val writerBufferSize = Runtime.getRuntime().maxMemory() / 20 / (1024*1024)
    val queryCacheSize = Runtime.getRuntime().maxMemory() / 5
    writerConfig.setRAMBufferSizeMB(writerBufferSize)
    writerConfig.setMaxBufferedDocs(10240)
    writer = new IndexWriter(dir, writerConfig)
    val queryCache = new LRUQueryCache(100000, queryCacheSize)
    IndexSearcher.setDefaultQueryCache(queryCache)
    searcherManager = new SearcherManager(writer, true, true, null)
    this
  }

  override def close(): Unit = {
    searcherManager.close()
    writer.close()
    analyzer.close()
    dir.close()
  }

  private def indexNodeWithoutCommit(node: StoredNodeWithProperty, forExactlySearch: Boolean) = {
    val doc = new Document()
    doc.add(new StringField("_ID", node.id.toString, Field.Store.YES))// TODO opt indexing on node id
    val kvs = try {
      _index.propertyIds.map(prop => (prop.toString, node.properties.get(prop).getOrElse(
        throw NodeAttribute404Exception(s"prop ${prop} of index ${_index} Not Indexed")
      ).asInstanceOf[String]))
    } catch {
      case e: ClassCastException => throw UnsupportedIndexingFieldTypeException(e.getMessage)// TODO opt indexing on int att
      case e: Exception => throw e
    }
    kvs.foreach { kv =>
      forExactlySearch match {
        case true => doc.add(new StringField(kv._1, kv._2, Field.Store.NO))
        case false => doc.add(new TextField(kv._1, kv._2, Field.Store.NO))
      }
    }
    writer.addDocument(doc)
  }

  override def indexNode(node: StoredNodeWithProperty, forExactlySearch:Boolean) = {
    indexNodeWithoutCommit(node, forExactlySearch)
    writer.commit()
  }

  override def indexBatch(nodes: Iterator[StoredNodeWithProperty], forExactlySearch:Boolean) = {
    nodes.foreach(indexNodeWithoutCommit(_, forExactlySearch))
    writer.commit()
  }

  private def buildQuery(kv: Map[String, String]): Query = {
    val finalQuery = new BooleanQuery.Builder()
    kv.map{ fv =>
      finalQuery.add(new TermQuery(new Term(fv._1, fv._2)), BooleanClause.Occur.MUST)
    }
    finalQuery.build()
  }

  def delete(kv: Map[String, String]): Unit = {
    writer.deleteDocuments(buildQuery(kv))
    writer.commit()
  }

  private def deleteAll(): Unit = {
    writer.deleteAll()
    writer.commit()
  }


  private def getNodeByDocId(searcher: IndexSearcher, docId: Int) = {
    searcher.doc(docId).get("_ID").toLong
  }

  override def search(terms: Map[String, String]): Iterator[Long] = {//todo optimize count query
    var searcher: IndexSearcher = null
    try {
      searcherManager.maybeRefresh()
      searcher = searcherManager.acquire()//; val reader = DirectoryReader.open(writer); new IndexSearcher(reader)}
      val query = buildQuery(terms)
      val docs = searcher.search(query, Int.MaxValue, Sort.INDEXORDER)
      logger.debug(s"searching $query, ${docs.totalHits}")
      val iter = docs.scoreDocs.map(d => {
        getNodeByDocId(searcher, d.doc)
      }).toIterator
      iter
    }
    finally {
      searcherManager.release(searcher)
    }
  }

  override def destroy(): Unit = {
    deleteAll()
    close()
    if (fileDir.exists()) FileUtils .deleteDirectory(fileDir)
  }
}

case class UnsupportedIndexingFieldTypeException(message: String) extends  Exception (message)
case class NodeAttribute404Exception(message: String) extends  Exception (message)