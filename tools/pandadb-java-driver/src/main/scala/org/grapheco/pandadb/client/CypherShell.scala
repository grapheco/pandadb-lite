package org.grapheco.pandadb.client

import org.grapheco.lynx.LynxResult
import org.jline.reader.{LineReader, LineReaderBuilder}
import org.jline.terminal.TerminalBuilder
import org.grapheco.pandadb.util.{Logging, TimeUtil}
/**
 * @Author renhao
 * @Description:
 * @Data 2024/9/9 14:51
 * @Modified By:
 */
object CypherShell extends Logging{

  def main(args: Array[String]): Unit = {

    val terminal = TerminalBuilder.terminal()
    val lineReader: LineReader = LineReaderBuilder.builder().terminal(terminal).build()

    val options = parseArgs(args)
    val url = options.getOrElse("a", "127.0.0.1:7600")
    val host = url.split(":")(0)
    val port = url.split(":")(1).toInt
    val user = options.getOrElse("u", "panda")
    val password = options.getOrElse("p", "panda")
    println("Welcome to the PandaDB Cypher-line interface!")
    val driver = new PandaDBDriver(host, port, user, password)
    val session: Session = driver.session()
    var continue = true
    if(options.contains("f")){
      val filePath = options.get("f").get
      println(s"Execute command from file $filePath")
      executeCommandsFromFile(session, filePath)
      System.exit(0)
    }else if(System.in.available() > 0){
      println("Execute commands from standard input")
      executeCommandsFromStdin(session)
      System.exit(0)
    }else{
      while (continue){
        val input = lineReader.readLine("pandadb> ")
        input.trim match {
          case "exit" =>
            println("PandaDB-Cypher-line exit")
            session.close()
            driver.shutdown()
            continue = false
            System.exit(0)
          case command =>
            try{
              val tx = session.beginTransaction()
              var result: LynxResult = null
              try{
                command.split(";").foreach(query=>{
                  val time1 = TimeUtil.timingT("",{
                    result = tx.executeQuery(query).cache()
                  })
                  println(result.asString())
                  println(s"completed after ${TimeUtil.millsSecond2Time(time1)}")
                })
              }catch {
                case e: Exception =>
                  tx.rollback()
                  throw e
              }
              tx.commit()
              tx.close()
            }catch {
              case e: Exception =>
                println(e.getMessage)
                e.getStackTrace.foreach(println)
            }
        }
      }
    }
  }
  def parseArgs(args: Array[String]): Map[String, String] = {
    val argMap = scala.collection.mutable.Map[String, String]()
    var i = 0
    while (i < args.length) {
      args(i) match {
        case "-a" =>
          if (i + 1 < args.length) {
            argMap("a") = args(i + 1)
            i += 1
          }
        case "-f" =>
          if (i + 1 < args.length) {
            argMap("f") = args(i + 1)
            i += 1
          }
        case "-u" =>
          if (i + 1 < args.length) {
            argMap("u") = args(i + 1)
            i += 1
          }
        case "-p" =>
          if (i + 1 < args.length) {
            argMap("p") = args(i + 1)
            i += 1
          }
        case _ =>
          println(s"Unknown argument: ${args(i)}")
      }
      i += 1
    }
    argMap.toMap
  }

  def executeCommandsFromFile(session: Session, filePath: String): Unit = {
    try {
      val source = scala.io.Source.fromFile(filePath)
      for (line <- source.getLines()) {
        val trimmedLine = line.trim
        if (trimmedLine.nonEmpty && !trimmedLine.startsWith("#")) {
          try {
            trimmedLine.split(";").foreach(query => {
              session.run(query).cache()
              println(s"Successfully executed Cypher $query")
            })
          } catch {
            case e: Exception =>
              println(s"Error executing command: $trimmedLine")
              println(e.getMessage)
          }
        }
      }
      source.close()
    } catch {
      case e: Exception =>
        println(s"Unable to read file: $filePath")
        println(e.getMessage)
    }
  }

  def executeCommandsFromStdin(session: Session): Unit = {
    val source = scala.io.Source.stdin
    for (line <- source.getLines()) {
      val trimmedLine = line.trim
      if (trimmedLine.nonEmpty && !trimmedLine.startsWith("#")) {
        try {
          trimmedLine.split(";").foreach(query => {
            session.run(query).cache()
            println(s"Successfully executed Cypher $query")
          })
        } catch {
          case e: Exception =>
            println(s"Error executing command: $trimmedLine")
            println(e.getMessage)
        }
      }
    }
  }
}
