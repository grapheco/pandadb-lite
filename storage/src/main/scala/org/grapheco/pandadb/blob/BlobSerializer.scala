package org.grapheco.pandadb.blob

import io.netty.buffer.ByteBuf
import org.grapheco.pandadb.serializer.BaseSerializer

object BlobSerializer extends BaseSerializer {

  def decodeBlobPointer(byteBuf: ByteBuf): BlobId = {
    BlobId(_decodeStringWithFlag(byteBuf))
  }

  def decodeSBlobPointer(byteBuf: ByteBuf): SBlobPointer = {
    SBlobPointer()
  }
}
