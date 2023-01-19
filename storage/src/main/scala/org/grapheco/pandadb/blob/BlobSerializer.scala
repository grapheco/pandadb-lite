package org.grapheco.pandadb.blob

import io.netty.buffer.ByteBuf
import org.grapheco.pandadb.serializer.BaseSerializer

object BlobSerializer extends BaseSerializer {

  def decodeBlobPointer(byteBuf: ByteBuf): BlobPointer = {
    BlobPointer()
  }

  def decodeSBlobPointer(byteBuf: ByteBuf): SBlobPointer = {
    SBlobPointer()
  }
}
