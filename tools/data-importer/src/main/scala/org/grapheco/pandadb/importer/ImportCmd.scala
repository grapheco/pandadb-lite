package org.grapheco.pandadb.importer

import org.grapheco.pandadb.PandaInstanceContext
import org.grapheco.pandadb.exception.{DataImportException, PandaDBException}
import org.grapheco.pandadb.util.Logging

import java.io.{File, FileReader}
import java.util.Properties

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 11:41 2021/1/14
 * @Modified By:
 */
case class ImportCmd(args: Array[String]) extends Logging{
  val funcName: String = args(0)
  val initConfig: Unit = {
    val confPath = _getArgByName("conf")
    if(!confPath.isEmpty)_initContext(new File(confPath))
  }
  val database: File = {
    val path = _getArgByName("db-path")
    new File(path)
  }

  val nodeFileList: List[File] = {
    val nodesFilesPath: Array[String] = _getArgByName("nodes").split(",")
    if(nodesFilesPath(0) == "") {
      throw new DataImportException("No node file detected.")
    } else {
      nodesFilesPath.map(filePath => new File(filePath)).toList
    }
  }
  val relFileList: List[File] = {
    val relsFilesPath: Array[String] = _getArgByName("relationships").split(",")
    if (relsFilesPath(0) == "") {
      List[File]()
    } else {
      relsFilesPath.map(filePath => new File(filePath)).toList
    }
  }
  val exportDBPath: File = {
    val dbFile = new File(_getArgByName("db-path"))
    if (!dbFile.exists()) dbFile.mkdirs()
    if (!dbFile.isDirectory || dbFile.listFiles().length != 0) {
      throw new DataImportException(s"The export db path ${dbFile.getAbsolutePath} is not an empty directory.")
    }
    dbFile
  }
  val advancdeMode: Boolean = {
    val flag = _getArgByName("advanced-mode", "false")
    if (flag.equals("true")) true
    else false
  }

  val nodeDBPath: String = {
    val path = _getArgByName("nodeDBPath")
    if (advancdeMode && path == "") throw new DataImportException("nodeDBPath is blank.")
    path
  }
  val nodeLabelDBPath: String = {
    val path = _getArgByName("nodeLabelDBPath")
    if (advancdeMode && path == "") throw new DataImportException("nodeLabelDBPath is blank.")
    path
  }
  val relationDBPath: String = {
    val path = _getArgByName("relationDBPath")
    if (advancdeMode && path == "") throw new DataImportException("relationDBPath is blank.")
    path
  }
  val inRelationDBPath: String = {
    val path = _getArgByName("inRelationDBPath")
    if (advancdeMode && path == "") throw new DataImportException("inRelationDBPath is blank.")
    path
  }
  val outRelationDBPath: String = {
    val path = _getArgByName("outRelationDBPath")
    if (advancdeMode && path == "") throw new DataImportException("outRelationDBPath is blank.")
    path
  }
  val relationTypeDBPath: String = {
    val path = _getArgByName("relationTypeDBPath")
    if (advancdeMode && path == "") throw new DataImportException("relationTypeDBPath is blank.")
    path
  }

  val rocksDBConfFilePath: String = {
    val confFilePath = _getArgByName("rocksConf")
    if (confFilePath.equals("")) {
      println("warning: default rocksConf used.")
      "default"
    }
    else confFilePath
  }

  val delimeter: String = {
    val delimeter = _getArgByName("delimeter")
    if (delimeter.length > 1) throw new Exception(s"The delimeter takes only one character, modify your input $delimeter please.")
    if (delimeter.length == 1) _transferDelimeter(delimeter)
    else ","
  }

  val arrayDelimeter: String = {
    val arrayDelimeter: String = _getArgByName("array-delimeter")
    if (arrayDelimeter.length > 1) throw new Exception(s"The array-delimeter takes only one character, modify your input $arrayDelimeter please.")
    if (arrayDelimeter.length == 1) _transferDelimeter(arrayDelimeter)
    else "|"
  }

  private def _getArgByName(name: String): String = {
    val filtered: Array[String] = args.filter(arg => arg.startsWith(s"--$name=")).map(arg => arg.replace(s"--$name=", ""))
    if (filtered.length == 0) ""
    else filtered.mkString(",")
  }

  private def _getArgByName(name: String, default: String): String = {
    val filtered: Array[String] = args.filter(arg => arg.startsWith(s"--$name=")).map(arg => arg.replace(s"--$name=", ""))
    if (filtered.length == 0) default
    else filtered.mkString(",")
  }

  private def _transferDelimeter(srcDelimeter: String): String = {
    val needTransfer: Boolean = srcDelimeter.equals("|")
    if (needTransfer) s"\\$srcDelimeter"
    else srcDelimeter
  }

  private def _initContext(configFile: File) = {
    val props: Properties = new Properties()
    props.load(new FileReader(configFile))
    PandaInstanceContext.setDataPath(props.getProperty("datapath"))
    PandaInstanceContext.setPort(props.getProperty("port").toInt)
//    if (props.containsKey("esHostName") && props.containsKey("esPort")) {
//      PandaInstanceContext.setESHostName(props.getProperty("esHostName"))
//      PandaInstanceContext.setESPort(props.getProperty("esPort").toInt)
//    }
//    if (props.containsKey("minioEndPoint") && props.containsKey("minioAccessKey")
//      && props.containsKey("minioSecretKey")) {
//      PandaInstanceContext.setMinioEndPoint(props.getProperty("minioEndPoint"))
//      logger.info(s"minioEndPoint:${PandaInstanceContext.getMinioEndPoint()}")
//      PandaInstanceContext.setMinioAccessKey(props.getProperty("minioAccessKey"))
//      PandaInstanceContext.setMinioSecretKey(props.getProperty("minioSecretKey"))
//      PandaInstanceContext.setMinioBucketName(props.getProperty("minioBucketName"))
//      PandaInstanceContext.setMinioBucketName {
//        if (props.containsKey("minioBucketName")) props.getProperty("minioBucketName")
//        else "default"
//      }
//    }
//    if (props.containsKey("blobESHostName") && props.containsKey("blobESPort")) {
//      PandaInstanceContext.setBlobESHostName(props.getProperty("blobESHostName"))
//      PandaInstanceContext.setBlobESPort(props.getProperty("blobESPort").toInt)
//    }
  }

}
