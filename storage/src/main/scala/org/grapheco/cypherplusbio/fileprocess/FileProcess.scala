package org.grapheco.cypherplusbio.fileprocess

import org.grapheco.cypherplusbio.fileprocess.FileNormalize.{normalize, remove}

import java.nio.file.{Files, Paths, StandardOpenOption}
import scala.collection.mutable
import scala.io.Source

/** todo
 * @author cai584770
 * @date 2023/12/25 15:13
 * @Version
 */
object FileProcess {

  val testpath = "D:/GithubRepository/pandadb-lite/storage/src/test/fileprocess/inputdata/file011.txt"

  /***
   * process single sequence file, get file information and normalize the sequence
   * @param filePath
   */
  def processFile(filePath:String):String={
    val source = Source.fromFile(filePath)

    var information = new String
    var sequence = new String
    try {
      information = source.getLines().next()
      sequence = source.getLines().drop(1).mkString("\n")
      sequence = FileNormalize.normalize(remove(sequence))
      writeStringToFile(information+"\n",filePath,false)
      writeStringToFile(sequence,filePath)
    } finally {
      source.close()
    }

    information
  }


  /***
   * process input file
   * @param filePath file path
   * @param folderPath folder Path
   * @return
   */
  def processFile(filePath: String, folderPath: String): Unit = {
    createFolder(folderPath)
    val delimiter = '>'
    val source = Source.fromFile(filePath)
    var buffer = new StringBuilder

    var information = new String
    var sequence = new String
    var chromosomeName = new String

    var tempPath = new String

    try {
      for (char <- source) {
        if (char == delimiter && buffer.nonEmpty) {
          var result = buffer.toString()
          information = getInformation(result)
          sequence = result.replace(information,"")
          sequence = FileNormalize.normalize(remove(sequence))

          chromosomeName = getChromosomeName(information)
          tempPath = folderPath+"/"+chromosomeName+".fa"
          writeStringToFile(">"+information,tempPath)
          writeStringToFile(sequence,tempPath)

          buffer.clear()
        } else {
          buffer += char
        }
      }

      val result = buffer.toString()
      if (result.nonEmpty) {
        information = getInformation(result)
        sequence = result.replace(information, "")
        sequence = FileNormalize.normalize(remove(sequence))

        chromosomeName = getChromosomeName(information)
        tempPath = folderPath + "/" + chromosomeName + ".fa"
        writeStringToFile(">" + information + "\n", tempPath)
        writeStringToFile(sequence, tempPath)
        //        resultArray = resultArray :+ result
      }
    } finally {
      source.close()
    }
  }

  /** *
   * find information
   *
   * @param data
   * @return all information of sequence
   */
  def getInformation(data: String): String = {
    val newlineIndex = data.indexOf('\n')
    val resultString = if (newlineIndex != -1) {
      val deletedContent = data.substring(0, newlineIndex + 1)
      deletedContent
    } else {
      val deletedContent = data
      deletedContent
    }

    resultString
  }

  /***
   * get chromosome name
   * @param data information string
   * @return chromosome name
   */
  def getChromosomeName(data: String): String = {
    val regex = "(?i)chr(\\w*)".r
    val result = regex.findFirstMatchIn(data).fold("") { matchResult =>
      "chr" + matchResult.group(1)
    }
    result
  }

  /***
   * write string to file
   * @param content content
   * @param filePath file path
   * @param append true -> append write, false -> overwrite
   */
  def writeStringToFile(content: String, filePath: String, append: Boolean = true): Unit = {
    try {
      val options = if (append) {
        Seq(StandardOpenOption.CREATE, StandardOpenOption.APPEND)
      } else {
        Seq(StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)
      }

      Files.write(Paths.get(filePath), content.getBytes, options: _*)
    } catch {
      case e: Exception =>
        println(s"Error writing to file: $e")
    }
  }


  //  def writeStringToFile(content: String, filePath: String): Unit = {
//    try {
//      Files.write(Paths.get(filePath), content.getBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)
//    } catch {
//      case e: Exception =>
//        println(s"Error writing to file: $e")
//    }
//  }



  def createFolder(folderPath: String): Unit = {
    val path = Paths.get(folderPath)

    if (!Files.exists(path) || !Files.isDirectory(path)) {
      try {
        Files.createDirectories(path)
      } catch {
        case e: Exception => println(s"Error creating directory: $e")
      }
    } else {
      println(s"Directory '$folderPath' already exists.")
    }
  }


  def readToString(filePath:String):String = {
    val datasources = Source.fromFile(filePath)
    val datas = datasources.mkString
    datasources.close()
    datas
  }


  /***
   * divide target file if has some sequence
   * @return File order, information and sequence
   */
  def divide01(filePath:String): mutable.ListMap[Int, (String, String)]={
    val datasource = Source.fromFile(filePath)
    var datas: Array[String] = Array.empty[String]
    val emptyListMap: mutable.ListMap[Int, (String, String)] =
      mutable.ListMap.empty
    var inf: String = ""
    var sequence: String = ""
    var temptuple: (String, String) = null
    var count = 0

    try {
      datas = datasource.getLines().toArray // get data for file
    } finally {
      datasource.close()
    }

    for (data <- datas) { // process datas to a ListMap
      if (data.startsWith(">")) {
        if (sequence != "") { // store
          sequence = normalize(remove(sequence))

          temptuple = (inf, sequence)
          emptyListMap += (count -> temptuple)
          count += 1
        }

        inf = data // init key and value
        sequence = ""

      } else if (!data.equals(datas(datas.length - 1))) { // process sequence
        sequence = sequence + data
      } else { // process last line
        sequence = sequence + data
        sequence = normalize(remove(sequence))
        temptuple = (inf, sequence)
        emptyListMap += (count -> temptuple)
      }
    }

    emptyListMap
  }








}

