package org.grapheco.cypherplusbio

import org.apache.commons.io.IOUtils
import org.apache.http.impl.client.HttpClientBuilder
import org.grapheco.biopanda.compressA.sccg.SCCG
import org.grapheco.cypherplusbio.biosequence.BioSequenceId
import org.grapheco.cypherplusbio.fileprocess.{FileProcess, ReferenceFileReader, TargetFileReader}
import org.grapheco.lynx.cypherplus.Blob.fromURLInputStreamSource
import org.grapheco.lynx.cypherplus.{Blob, MimeType}
import org.grapheco.lynx.cypherplus.blob.{InputStreamSource, URLInputStreamSource}
import org.grapheco.pandadb.blob.BlobValueManager

import java.io._
import java.net.URL
import scala.collection.mutable

/**
 * @author cai584770
 * @date 2024/1/10 14:57
 * @Version
 */
object BioSequence {
  val httpClient = HttpClientBuilder.create().build();

  private class BioSequenceImpl(val information:String,val file:Blob)
    extends BioSequence {
    def withId(id: BioSequenceId): BioSequenceWithId = new BioSequenceWithIdImpl(information, file, id)
  }

  private class BioSequenceWithIdImpl(override val information: String, override val file:Blob, override val id: BioSequenceId)
    extends BioSequenceWithId {
  }

  def setId(bioSequence: BioSequence, id: BioSequenceId): BioSequenceWithId =
    new BioSequenceWithIdImpl(bioSequence.information, bioSequence.file,id)

  def makeBioSequence( information:String,file:Blob): BioSequence =
    new BioSequenceImpl(information,file)


  def fromBytes(bytes: Array[Byte]): BioSequence = {
    val flag = "$".getBytes()
    val flagIndex = bytes.indexOfSlice(flag)

    if (flagIndex != -1) {
      val informationBytes = bytes.slice(0, flagIndex)
      val blobBytes = bytes.slice(flagIndex + flag.length, bytes.length)

      val information = new String(informationBytes)
      val file: Blob = Blob.fromBytes(blobBytes)

      new BioSequenceImpl(information, file)
    } else {
      throw new IllegalArgumentException("Flag not found in the provided bytes.")
    }
  }

  val EMPTY: BioSequence = fromBytes(Array[Byte]());

  /***
   * import sequence file from file
   * @param targetFilePath target file path
   * @return biosequence
   */
  def fromFile(targetFilePath: String): BioSequence = {
    val information = FileProcess.processFile(targetFilePath)

    val targetFile = new File(targetFilePath)

    val file =  fromURLInputStreamSource(new URLInputStreamSource {
      override val url: String = targetFile.getCanonicalPath

      override def offerStream[T](consume: InputStream => T): T = {
        val fis = new FileInputStream(targetFile)
        val t = consume(fis)
        fis.close()
        t
      }
    },targetFile.length(),None)

    new BioSequenceImpl(information,file)
  }

  def makeReference(targetFilePath: String):BioSequence={
    val information = FileProcess.processFile(targetFilePath)

    val targetFile = new File(targetFilePath)

    val file = fromURLInputStreamSource(new URLInputStreamSource {
      override val url: String = targetFile.getCanonicalPath()

      override def offerStream[T](consume: InputStream => T): T = {
        val fis = new FileInputStream(targetFile)
        val t = consume(fis)
        fis.close()
        t
      }
    }, targetFile.length(), None)

    new BioSequenceImpl(information, file)
  }

  def fromFileWithCompress(targetFilePath:String,reference:BioSequence):Unit={
    val sccg = new SCCG





  }


  def fromURL(tarurl: String): BioSequence = {
    val p = "(?i)(http|https|file|ftp|ftps):\\/\\/[\\w\\-_]+(\\.[\\w\\-_]+)+([\\w\\-\\.,@?^=%&:/~\\+#]*[\\w\\-\\@?^=%&/~\\+#])?".r
    val uri = p.findFirstIn(tarurl).getOrElse(tarurl)

    val lower = uri.toLowerCase();
   if (lower.startsWith("file://")) {
      fromFile(tarurl);
    }
    else {
      fromBytes(IOUtils.toByteArray(new URL(uri)));
    }
  }

}

trait BioSequence extends Comparable[BioSequence] with Serializable{
  val information:String
  val file:Blob

  def toBytes(): Array[Byte] = {
    val fileBytes = file.toBytes
    val informationBytes = information.getBytes()
    val flag = "$".getBytes()
    val combinedBytes = informationBytes ++ flag ++ fileBytes

    combinedBytes
  }

  override def compareTo(bio: BioSequence) = this.file.length.compareTo(bio.file.length);

  override def toString = s"information=${information}";

  override def equals(obj: Any): Boolean = obj match {
    case biosequence: BioSequence =>
        information == biosequence.information && biosequence.file.equals(file)
    case _ => false
  }

}

trait BioSequenceWithId extends BioSequence{
  val id:BioSequenceId
}
