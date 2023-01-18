import io.minio.{GetObjectArgs, MinioClient, PutObjectArgs}
import io.netty.buffer.{ByteBuf, PooledByteBufAllocator}
import org.apache.commons.io.IOUtils
import org.apache.commons.io.output.ByteArrayOutputStream
import org.grapheco.lynx.cypherplus.Blob
import org.grapheco.pandadb.blob.SBlobPointer
import org.grapheco.pandadb.sblob.importer.SBLOBGenerator
import org.grapheco.pandadb.serializer.SBlobMetaDataSerializer
import org.junit.{Assert, Test}

import java.io.{BufferedInputStream, BufferedOutputStream, ByteArrayInputStream, File, FileInputStream, FileOutputStream, FilterInputStream, InputStream}


/**
 * @program: PandaDB-Embedded
 * @description:
 * @author: LiamGao
 * @create: 2022-03-17 17:30
 */
class SBlobGeneratorTest {
  private val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  @Test
  def test(): Unit = {
    val sourceIs = new SBLOBGenerator().initSBlob(1000, 1024)
    val generatedBytes = IOUtils.toByteArray(sourceIs)
    val generatedIsForUpload = new ByteArrayInputStream(generatedBytes)
    val generatedIsForValidation = new ByteArrayInputStream(generatedBytes)

    val expectedMetaDataLength: Int = {
      val lengthBytes: Array[Byte] = new Array[Byte](4)
      generatedIsForValidation.read(lengthBytes)
      val _bytebuf1: ByteBuf = allocator.directBuffer()
      _bytebuf1.writeBytes(lengthBytes)
      val length: Int = _bytebuf1.readInt()
      _bytebuf1.release()
      length
    }
    val expectedMetaDataMapInBytes: Array[Byte] = {
      val dataBytes = new Array[Byte](expectedMetaDataLength)
      generatedIsForValidation.read(dataBytes)
      dataBytes
    }


    val client = MinioClient.builder().endpoint("http://10.0.82.148:9001").credentials("myminioadmin", "myminioadmin").build()
    client.putObject(PutObjectArgs.builder().bucket("test-1w-1kb-bucket").`object`("1").stream(generatedIsForUpload, generatedIsForUpload.available(), -1).build())

    val readedIs1: FilterInputStream = client.getObject(GetObjectArgs.builder().`object`("1").bucket("test-1w-1kb-bucket").build())
    val readedBytes1 = IOUtils.toByteArray(readedIs1)

    val readedIs2: FilterInputStream = client.getObject(GetObjectArgs.builder().`object`("1").bucket("test-1w-1kb-bucket").build())
    val readedIsTransferred = IOUtils.toBufferedInputStream(readedIs2, 2048)
    val readedBytes2: Array[Byte] = {
      val totalLength = readedBytes1.length
      val bos: ByteArrayOutputStream = new ByteArrayOutputStream()
      val buf: Array[Byte] = new Array[Byte](1024)
      while (bos.size() < totalLength) {
        readedIsTransferred.read(buf)
        bos.write(buf)
      }
      val dataBytes = bos.toByteArray.slice(0, totalLength)
      bos.close()
      dataBytes
    }
    //    val readedBytes2: Array[Byte] = {
    //      val outputStream: ByteArrayOutputStream = new ByteArrayOutputStream()
    //      IOUtils.copy(readedIs2, outputStream)
    //      val bytes: Array[Byte] = new Array[Byte](readedBytes1.length)
    //      outputStream.toByteArray
    ////      outputStream.write(bytes)
    ////      bytes
    //    }
    //    val readed3: InputStream = IOUtils.toBufferedInputStream(readedIs2)
    //    val readedBytes2: Array[Byte] = {
    //      val bytes: Array[Byte] = new Array[Byte](readedBytes1.length)
    //      readed3.read(bytes)
    //      bytes
    //    }
    Assert.assertArrayEquals(readedBytes1, readedBytes2)
    Assert.assertArrayEquals(generatedBytes, readedBytes2)
    val readedIs = new ByteArrayInputStream(readedBytes1)
    //    Assert.assertArrayEquals(generatedBytes, readedBytes)

    println(readedIs.available())
    println(readedIs.available())
    Thread.sleep(200)
    println(readedIs.available())


    val actualMetaDataLength: Int = {
      val lengthBytes: Array[Byte] = new Array[Byte](4)
      readedIs.read(lengthBytes)
      val _bytebuf: ByteBuf = allocator.directBuffer()
      _bytebuf.writeBytes(lengthBytes)
      val metaDataLength: Int = _bytebuf.readInt()
      _bytebuf.release()
      metaDataLength
    }
    Assert.assertEquals(expectedMetaDataLength, actualMetaDataLength)

    val actualMetaDataMapBytes: Array[Byte] = {
      // 改造读取长字节数组
      val bos: ByteArrayOutputStream = new ByteArrayOutputStream()
      val buf: Array[Byte] = new Array[Byte](64)
      while (bos.size() < actualMetaDataLength) {
        readedIs.read(buf)
        bos.write(buf)

      }
      val dataBytes = bos.toByteArray.slice(0, actualMetaDataLength)
      bos.close()
      dataBytes
    }
    //    val metaDataBytes: Array[Byte] = new Array[Byte](metaDataLength)
    //    readedIs.read(metaDataBytes)
//    Assert.assertArrayEquals(expectedMetaDataMapInBytes, actualMetaDataMapBytes)
//    val actualMetaDataMap = SBlobMetaDataSerializer.decodeSBLOBMetaData(actualMetaDataMapBytes)

    //    Assert.assertEquals(expectedMetaDataMap.size, actualMetaDataMap.size)
    //    actualMetaDataMap
    //      .foreach{
    //      case (propName, (offset, length)) =>
    //        println(s"propName:${propName},offset:${offset},length:${length}")
    //    }
    //
    //    readedIs.skip(1022976)
    //    val actualBlobBytes: Array[Byte] = new Array[Byte](1024)
    //    readedIs.read(actualBlobBytes)
    //
    //    generatedIsForValidation.skip(1022976)
    //    val expectBlobBytes: Array[Byte] = new Array[Byte](1024)
    //    readedIs.read(expectBlobBytes)
    //    Assert.assertArrayEquals(expectBlobBytes,actualBlobBytes)
    //    blobBytes.foreach(x=>println(x.toInt))
    readedIs.close()
    sourceIs.close()
    generatedIsForUpload.close()
    generatedIsForValidation.close()
  }

  @Test
  def test1(): Unit = {
    val sourceIs = new SBLOBGenerator().initSBlob(1000, 1024)
    val generatedBytes = IOUtils.toByteArray(sourceIs)
    val generatedIsForUpload = new ByteArrayInputStream(generatedBytes)
    val generatedIsForValidation = new ByteArrayInputStream(generatedBytes)

    val expectedMetaDataLength: Int = {
      val lengthBytes: Array[Byte] = new Array[Byte](4)
      generatedIsForValidation.read(lengthBytes)
      val _bytebuf1: ByteBuf = allocator.directBuffer()
      _bytebuf1.writeBytes(lengthBytes)
      val length: Int = _bytebuf1.readInt()
      _bytebuf1.release()
      length
    }
    val expectedMetaDataMapInBytes: Array[Byte] = {
      val dataBytes = new Array[Byte](expectedMetaDataLength)
      generatedIsForValidation.read(dataBytes)
      dataBytes
    }


    val client = MinioClient.builder().endpoint("http://10.0.82.148:9001").credentials("myminioadmin", "myminioadmin").build()
    client.putObject(PutObjectArgs.builder().bucket("test-1w-1kb-bucket").`object`("1").stream(generatedIsForUpload, generatedIsForUpload.available(), -1).build())

    val readedIs1: FilterInputStream = client.getObject(GetObjectArgs.builder().`object`("1").bucket("test-1w-1kb-bucket").build())
    val readedBytes1 = IOUtils.toByteArray(readedIs1)

    val readedIs2: FilterInputStream = client.getObject(GetObjectArgs.builder().`object`("1").bucket("test-1w-1kb-bucket").build())
    val readedIsTransferred = IOUtils.toBufferedInputStream(readedIs2, 2048)
    val readedBytes2: Array[Byte] = {
      val totalLength = readedBytes1.length
      val bos: ByteArrayOutputStream = new ByteArrayOutputStream()
      val buf: Array[Byte] = new Array[Byte](1024)
      while (bos.size() < totalLength) {
        readedIsTransferred.read(buf)
        bos.write(buf)
      }
      val dataBytes = bos.toByteArray.slice(0, totalLength)
      bos.close()
      dataBytes
    }
    //    val readedBytes2: Array[Byte] = {
    //      val outputStream: ByteArrayOutputStream = new ByteArrayOutputStream()
    //      IOUtils.copy(readedIs2, outputStream)
    //      val bytes: Array[Byte] = new Array[Byte](readedBytes1.length)
    //      outputStream.toByteArray
    ////      outputStream.write(bytes)
    ////      bytes
    //    }
    //    val readed3: InputStream = IOUtils.toBufferedInputStream(readedIs2)
    //    val readedBytes2: Array[Byte] = {
    //      val bytes: Array[Byte] = new Array[Byte](readedBytes1.length)
    //      readed3.read(bytes)
    //      bytes
    //    }
    Assert.assertArrayEquals(readedBytes1, readedBytes2)
    Assert.assertArrayEquals(generatedBytes, readedBytes2)
    val readedIs = new ByteArrayInputStream(readedBytes1)
    //    Assert.assertArrayEquals(generatedBytes, readedBytes)

    println(readedIs.available())
    println(readedIs.available())
    Thread.sleep(200)
    println(readedIs.available())


    val actualMetaDataLength: Int = {
      val lengthBytes: Array[Byte] = new Array[Byte](4)
      readedIs.read(lengthBytes)
      val _bytebuf: ByteBuf = allocator.directBuffer()
      _bytebuf.writeBytes(lengthBytes)
      val metaDataLength: Int = _bytebuf.readInt()
      _bytebuf.release()
      metaDataLength
    }
    Assert.assertEquals(expectedMetaDataLength, actualMetaDataLength)

    val actualMetaDataMapBytes: Array[Byte] = {
      // 改造读取长字节数组
      val bos: ByteArrayOutputStream = new ByteArrayOutputStream()
      val buf: Array[Byte] = new Array[Byte](64)
      while (bos.size() < actualMetaDataLength) {
        readedIs.read(buf)
        bos.write(buf)
      }
      val dataBytes = bos.toByteArray.slice(0, actualMetaDataLength)
      bos.close()
      dataBytes
    }
    //    val metaDataBytes: Array[Byte] = new Array[Byte](metaDataLength)
    //    readedIs.read(metaDataBytes)
    Assert.assertArrayEquals(expectedMetaDataMapInBytes, actualMetaDataMapBytes)
    val actualMetaDataMap = SBlobMetaDataSerializer.decodeSBLOBMetaData(actualMetaDataMapBytes)

    val readedIs3: FilterInputStream = client.getObject(GetObjectArgs.builder().`object`("1").bucket("test-1w-1kb-bucket").build())
    val readedIsTransferred3 = IOUtils.toBufferedInputStream(readedIs3, 2048)

    val metadataLength3: Int = {
      val lengthBytes: Array[Byte] = new Array[Byte](4)
      readedIsTransferred3.read(lengthBytes)
      val _bytebuf: ByteBuf = allocator.directBuffer()
      _bytebuf.writeBytes(lengthBytes)
      val metaDataLength: Int = _bytebuf.readInt()
      _bytebuf.release()
      metaDataLength
    }
    val metadataMapBytes3: Array[Byte] = {
      // 改造读取长字节数组
      val bos: ByteArrayOutputStream = new ByteArrayOutputStream()
      val bufLength = {
        (metadataLength3 - 1024) <= 0 match {
          case true => metadataLength3
          case _ => 1024
        }
      }
      val buf: Array[Byte] = new Array[Byte](bufLength)
      while (bos.size() < (metadataLength3 - bufLength)) {
        readedIsTransferred3.read(buf)
        bos.write(buf)
      }
      val remainReadLength = metadataLength3 - bos.size()
      readedIsTransferred3.read(buf, 0, remainReadLength)
      bos.write(buf, 0, remainReadLength)
      val dataBytes = bos.toByteArray
      bos.close()
      dataBytes
    }
    Assert.assertArrayEquals(expectedMetaDataMapInBytes, metadataMapBytes3)
    //    Assert.assertEquals(expectedMetaDataMap.size, actualMetaDataMap.size)
    //    actualMetaDataMap
    //      .foreach{
    //      case (propName, (offset, length)) =>
    //        println(s"propName:${propName},offset:${offset},length:${length}")
    //    }
    //
    //    readedIs.skip(1022976)
    //    val actualBlobBytes: Array[Byte] = new Array[Byte](1024)
    //    readedIs.read(actualBlobBytes)
    //
    //    generatedIsForValidation.skip(1022976)
    //    val expectBlobBytes: Array[Byte] = new Array[Byte](1024)
    //    readedIs.read(expectBlobBytes)
    //    Assert.assertArrayEquals(expectBlobBytes,actualBlobBytes)
    //    blobBytes.foreach(x=>println(x.toInt))
    readedIs.close()
    sourceIs.close()
    generatedIsForUpload.close()
    generatedIsForValidation.close()
  }

  @Test
  def test2(): Unit = {
    val client = MinioClient.builder().endpoint("http://10.0.82.148:9001").credentials("myminioadmin", "myminioadmin").build()
    val stream = new FileInputStream(new File("D:\\picture\\1.jpg"))
    client.putObject(PutObjectArgs.builder().bucket("test-1w-1kb-bucket").`object`("1.jpg").stream(stream, stream.available(), -1).build())
    val is = client.getObject(GetObjectArgs.builder().`object`("1.jpg").bucket("test-1w-1kb-bucket").build())
    val bos = new BufferedOutputStream(new FileOutputStream("D:\\picture\\11.jpg"))
    bos.write(IOUtils.toByteArray(is))
    bos.flush()
    bos.close()
    is.close()
  }

  protected def _getSBlobMetaMap(is: InputStream): Map[String, (Long, Int)] = {
    val metaDataLengthBytes: Array[Byte] = new Array[Byte](4)
    is.read(metaDataLengthBytes)
    val _bytebuf: ByteBuf = allocator.directBuffer()
    _bytebuf.writeBytes(metaDataLengthBytes)
    val metaDataLength: Int = _bytebuf.readInt()
    _bytebuf.release()
    val metaDataBytes: Array[Byte] = new Array[Byte](metaDataLength)
    is.read(metaDataBytes)
    SBlobMetaDataSerializer.decodeSBLOBMetaData(metaDataBytes)
  }

  protected def _getBlobByOffsetAndLength(offset: Long, length: Int, is: InputStream): Blob = {
    is.skip(offset)
    val blobBytes: Array[Byte] = new Array[Byte](length)
    is.read(blobBytes)
    val blob = Blob.fromBytes(blobBytes)
    blob
  }

}
