package org.grapheco.pandadb.blob

import org.apache.commons.io.IOUtils
import org.apache.http.client.methods.{HttpGet, HttpHead}
import org.apache.http.impl.client.HttpClientBuilder
import org.grapheco.pandadb.blob.BlobFactory.httpClient
import org.junit.jupiter.api.Test

/**
 * @Author renhao
 * @Description:
 * @Data 2024/6/24 10:42
 * @Modified By:
 */
class BlobTest {

  private val httpClient = HttpClientBuilder.create().build();

  @Test
  def factoryTest(): Unit = {
    val httpUrl = "http://123.57.70.17/wp-content/uploads/2023/03/cropped-logo.jpg"

    val head = new HttpHead(httpUrl)
    val resp = httpClient.execute(head)
    val mime = resp.getFirstHeader("Content-Type").getValue
    resp.close()


    val entity = new HttpGet(httpUrl)
    val respEntity = httpClient.execute(entity)

    val blob = new BytesBlob(IOUtils.toByteArray(respEntity.getEntity.getContent), _mimeType = Some(mime))
    respEntity.close()

    println(blob)
  }
}
