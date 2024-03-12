package org.grapheco.cypherplusbio.fileprocess

import java.io.{BufferedWriter, FileWriter}
import scala.io.Source
import scala.util.matching.Regex
import scala.xml.dtd.EMPTY

/**
 * @author cai584770
 * @date 2023/12/22 15:20
 * @Version
 */
object FileNormalize {

  /** *
   * normalize sequence
   *
   * @param data remove blank for result
   * @return normalize sequence
   */
  def normalize(data: String): String = {
    val sequence: String = data.grouped(63).mkString("\n")
    sequence
  }

  /** *
   * remove blank characters for sequence file
   *
   * @param data sequence
   * @return no blank characters sequence
   */
  def remove(data: String): String = {
    val sequence: String = data.replaceAll("\\s", "")
    sequence
  }


  def splitString(input: String): Array[String] = {
    val sections = input.split("(?=>)")
    val nonEmptySections = sections.filter(_.nonEmpty)
    val result = nonEmptySections.map(">" + _)

    result
  }



}
