package org.grapheco.pandadb.sblob.importer

import org.grapheco.pandadb.sblob.importer.MinioTypeManager.ObjectName

import java.io.InputStream

/**
 * @Author: tianyao
 * @Description: TODO
 * @Date: 2023/2/22 17:44
 * @Modified By:
 */
trait BlobWriter {

  def putBlob(objectName: ObjectName, stream: InputStream): Boolean

}
