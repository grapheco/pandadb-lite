package org.grapheco.pandadb.store.index

import java.nio.file.Paths
import org.apache.commons.io.FileUtils
import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Document, Field, StringField, TextField}
import org.apache.lucene.index.{IndexWriter, IndexWriterConfig, Term}
import org.apache.lucene.search.{BooleanClause, BooleanQuery, IndexSearcher, LRUQueryCache, Query, SearcherManager, Sort, TermQuery}
import org.apache.lucene.store.FSDirectory
import org.grapheco.pandadb.serializer.BaseSerializer
import org.grapheco.pandadb.serializer.KeyConverter.PropertyId
import org.grapheco.pandadb.store.node.StoredNodeWithProperty
import org.grapheco.pandadb.util.Logging

import java.io.File
import scala.collection.mutable.ArrayBuffer

class NativeFulltextIndexHandler extends IndexHandler with Logging{

  private var fileDir: File = _
  private var analyzer: StandardAnalyzer = null
  private var searcherManagers: Seq[SearcherManager] = null
  private var _index: PandadbIndex = null

  private var directoryPaths: Seq[String] = _
  private var writers: Seq[IndexWriter] = _

  override def getPropId: PropertyId = _index.propertyIds.head

  override def open(index: PandadbIndex, path: String, shardsNum:Int=4): IndexHandler = this.synchronized {
    logger.debug(s"opening $index from $path")
    _index = index
    fileDir = new File(path)
    analyzer = new StandardAnalyzer()

    val queryCacheSize = Runtime.getRuntime().maxMemory() / 5
    val queryCache = new LRUQueryCache(100000, queryCacheSize)
    IndexSearcher.setDefaultQueryCache(queryCache)

    directoryPaths = for(i <- 0 to shardsNum-1) yield path+s"/shard$i"
    writers = directoryPaths.map(path => new IndexWriter(FSDirectory.open(Paths.get(path)), getWriterConfig))
    searcherManagers = writers.map(new SearcherManager(_, true, true, null))
    this
  }
  def getWriterConfig(): IndexWriterConfig ={
    val writerConfig: IndexWriterConfig = new IndexWriterConfig(analyzer)
    val writerBufferSize = Runtime.getRuntime().maxMemory() / 20 / (1024 * 1024)
    writerConfig.setRAMBufferSizeMB(writerBufferSize)
    writerConfig.setMaxBufferedDocs(10240)
    writerConfig
  }

  override def close(): Unit = {
    analyzer.close()
    writers.foreach(_.close())
    searcherManagers.foreach(_.close())
  }

  private def indexNodeWithoutCommit(node: (Array[Byte], Long), forExactlySearch: Boolean) = {
    val doc = new Document()
    doc.add(new StringField("_ID", node._2.toString, Field.Store.YES))// TODO opt indexing on node id
//    val kvs = try {
//      //TODO Some nodes with the same label do not have this attribute
//      _index.propertyIds.map(prop => (prop.toString, node.properties.get(prop).getOrElse(
//        null
////        throw NodeAttribute404Exception(s"prop ${prop} of index ${_index} Not Indexed")
//      ).asInstanceOf[String])).filter(prop=>prop._2!=null)
//    } catch {
//      case e: ClassCastException => throw UnsupportedIndexingFieldTypeException(e.getMessage)// TODO opt indexing on int att
//      case e: Exception => throw e
//    }
    val kv = (_index.propertyIds.head.toString, BaseSerializer.decodeAny(node._1).asInstanceOf[String])
    forExactlySearch match {
      case true => doc.add(new StringField(kv._1, kv._2, Field.Store.NO))
      case false => doc.add(new TextField(kv._1, kv._2, Field.Store.NO))
    }
    val writer_sub = writers(Math.abs(node._2 % writers.length).toInt)
    writer_sub.addDocument(doc)
  }

  override def indexNode(kv: (Array[Byte], Long), forExactlySearch:Boolean) = {
    indexNodeWithoutCommit(kv, forExactlySearch)
    writers.foreach(_.commit())
  }

  override def indexBatch(nodes: Iterator[(Array[Byte], Long)], forExactlySearch:Boolean) = {
    nodes.foreach(indexNodeWithoutCommit(_, forExactlySearch))
    writers.foreach(_.commit())
  }

  private def buildQuery(kv: Map[String, String]): Query = {
    val finalQuery = new BooleanQuery.Builder()
    kv.map{ fv =>
      finalQuery.add(new TermQuery(new Term(fv._1, fv._2)), BooleanClause.Occur.MUST)
    }
    finalQuery.build()
  }

  def delete(kv: Map[String, String]): Unit = {
    writers.foreach(_.deleteDocuments(buildQuery(kv)))
    writers.foreach(_.commit())
  }

  private def deleteAll(): Unit = {
    writers.foreach(_.deleteAll())
    writers.foreach(_.commit())
  }


  private def getNodeByDocId(searcher: IndexSearcher, docId: Int) = {
    searcher.doc(docId).get("_ID").toLong
  }

  override def search(terms: Map[String, Any]): Iterator[Long] = {//todo optimize count query
    val searchers = new ArrayBuffer[IndexSearcher]
    try {
      searcherManagers.foreach(s=>{
        s.maybeRefresh()
        searchers.append(s.acquire())
      })
      val query = buildQuery(terms.map(x=>(x._1, x._2.asInstanceOf[String])))
      searchers.map(searcher=>{
        val docs = searcher.search(query, Int.MaxValue, Sort.INDEXORDER)
        logger.debug(s"searching $query, ${docs.totalHits}")
        val iter = docs.scoreDocs.map(d => {
          getNodeByDocId(searcher, d.doc)
        }).toIterator
        iter
      }).reduce(_++_)
    }
    finally {
      searcherManagers.zip(searchers)
        .map(x=>x._1.release(x._2))
    }
  }

  override def destroy(): Unit = {
    deleteAll()
    close()
    if (fileDir.exists()) FileUtils.deleteDirectory(fileDir)
  }

  override def updateIndex(array: Array[Byte], nodeId: Long, newValue: Array[Byte]): Unit = {
    deleteIndex(array, nodeId)
    indexNode((newValue, nodeId))
  }

  override def deleteIndex(array: Array[Byte], nodeId: Long): Unit = {
    delete(Map(_index.propertyIds.head.toString->BaseSerializer.decodeAny(array).asInstanceOf[String]))
  }
}

case class UnsupportedIndexingFieldTypeException(message: String) extends  Exception (message)
case class NodeAttribute404Exception(message: String) extends  Exception (message)