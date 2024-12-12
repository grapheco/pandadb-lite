package org.grapheco.pandadb.functions

import org.grapheco.lynx.func.LynxProcedure
import org.grapheco.lynx.types.composite.{LynxList, LynxMap}
import org.grapheco.lynx.types.property.{LynxBoolean, LynxNull, LynxString}
import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.facade.PandaTransactionImpl
import org.grapheco.pandadb.util.Logging
import org.json.JSONObject

import java.time.LocalDate
import java.time.format.DateTimeFormatter
import scala.io.Source

class GraphBulkOperator(pandaTransactionImpl: PandaTransactionImpl) extends Logging {

  @LynxProcedure(name = "db.delete.relType")
  def deleteRelationByType(list: LynxList): LynxString = {
    list.value.foreach(relType => pandaTransactionImpl.deleteRelationsByType(relType.value.asInstanceOf[String]))
    LynxString(s"delete Relationship ${list.value.map(_.value.asInstanceOf[String]).mkString(";")}")
  }

  @LynxProcedure(name = "db.export.json")
  def export(label: LynxString, path: LynxString): LynxString = {
    val iter = pandaTransactionImpl.getNodeByLabel(label.value)
    import java.io.{File, FileWriter, BufferedWriter}

    val file = new File(s"${path.value}/${label.value}.json")
    val writer = new BufferedWriter(new FileWriter(file, true)) // 'true' enables appending

    while(iter.hasNext){
      val node = iter.next()
      val jo = new JSONObject()
      node.keys.foreach(key => {
        jo.put(key.value, node.property(key).getOrElse(LynxNull).value)
      })
      writer.write(jo.toString)
      writer.newLine()
    }
    writer.close()
    LynxString(s"Generate JSON file：${path.value}/${label.value}.json")
  }

  private val pandaDBHome = PandaInstanceContext.getPandaHome
  @LynxProcedure(name = "load csv with headers from")
  def loadCSV(path: LynxString, delimiter: LynxString = LynxString(",")): LynxList = {
    val iterator: Iterator[LynxMap] = parseCSV(pandaDBHome + "/import" + path.value, delimiter.value).map(m => {
      val map: Map[String, LynxString] = m.map(kv => (kv._1, LynxString(kv._2)))
      LynxMap(map)
    })
    LynxList(iterator.toList)
  }

  @LynxProcedure(name = "import.node.csv")
  def createNodeFromCSV(path: LynxString, delimiter: LynxString, labels: LynxList, list: LynxList): LynxString = {
    val iter = parseCSVWithType(pandaDBHome + "/import" + path.value, delimiter.value, list)
    pandaTransactionImpl.addNodeByBatch(iter, labels.value.map(_.value.asInstanceOf[String]))
    LynxString("import complete")
  }

  @LynxProcedure(name = "check.index")
  def checkIndexStatus(nodeLabel:LynxString, propKey: LynxString): LynxBoolean =
    LynxBoolean(pandaTransactionImpl.checkIndexStatus(nodeLabel.value, propKey.value))
  @LynxProcedure(name = "create.relation")
  def generalRelByNodePropJoin(startNodeLabel: LynxString, startNodeProp:LynxString, endNodeLabel: LynxString, endNodeProp: LynxString, relType: LynxString): LynxString = {
    pandaTransactionImpl.generalRelByNodePropJoin(startNodeLabel.v, startNodeProp.v, endNodeLabel.v, endNodeProp.v, relType.v)
    LynxString(s"${startNodeLabel.v}:${startNodeProp.v}-[:$relType]-${endNodeLabel.v}:${endNodeProp.v} 导入完成")
  }


  private def parseCSV(filePath: String, delimiter: String = ","): Iterator[Map[String, String]] = {
    val source = Source.fromFile(filePath)
    val lines = source.getLines()

    // Assume the first line contains headers
    val headers = if (lines.hasNext) lines.next().split(delimiter).map(_.trim) else Array.empty[String]

    // Create an iterator that converts each line to a Map
    val maps = lines.map { line =>
      val values = line.split(delimiter).map(_.trim)
      headers.zip(values).toMap
    }
    maps
  }

  private def parseCSVWithType(filePath: String, delimiter: String = ",", list: LynxList): Iterator[Map[String, Any]] = {
    val source = Source.fromFile(filePath)
    val lines = source.getLines()
    logger.info(list.value.mkString("|"))
    val keyMap = list.value.map(_.value.asInstanceOf[String]).map(_.split(":"))
      .map(x=>if(x.length==2) (x(0),x(1)) else (x(0), x(0))).toMap
    logger.info(keyMap.toArray.mkString("|"))
    // Assume the first line contains headers
    val headers = if (lines.hasNext) lines.next().split(delimiter).map(_.trim) else Array.empty[String]
    logger.info(s"headers ${headers.mkString("|")}")
    // Create an iterator that converts each line to a Map
    val iter = lines.map { line =>
      val values = line.split(delimiter).map(_.trim)
      val m = headers.zip(values).toMap
      val map = scala.collection.mutable.Map[String, Any]()
      m.foreach(kv => {
        val key = kv._1.split(":")(0)
        val newKey = keyMap.get(key)
        if(newKey.nonEmpty){
          val value = {
            if(kv._1.split(":").length == 2){
              kv._1.split(":")(1).toLowerCase match{
                case "long" => try {kv._2.toLong} catch {case e: Exception => null}
                case "int" => try {kv._2.toInt} catch {case e: Exception => null}
                case "string" => kv._2
                case "double" => try {kv._2.toDouble} catch {case e: Exception => null}
                case "date" => {
                  try{
                    val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
                    LocalDate.parse(kv._2, formatter)
                  }catch {
                    case e:Exception => null
                  }
                }
                case _ => kv._2
              }
            }else kv._2
          }
          map.put(newKey.get, value)
        }
      })
      map.toMap
    }
    iter
  }
}
