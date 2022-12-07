package org.grapheco.pandadb.blob

import io.netty.buffer.{ByteBuf, PooledByteBufAllocator}
import org.grapheco.lynx.cypherplus.blob.BlobId
import org.grapheco.lynx.cypherplus.{BlobWithId, MimeType, MimeTypeFactory}
import org.grapheco.pandadb.serializer.BaseSerializer

object BlobSerializer extends BaseSerializer {

  val allocator: PooledByteBufAllocator = PooledByteBufAllocator.DEFAULT

  //The Buf should be cleared after each use, if not exported.
  def encodeBlobPointer(pointer: BlobPointer): Array[Byte] = {
    val _bytebuf: ByteBuf = allocator.directBuffer()
    _bytebuf.writeLong(pointer.id.id1)
    _bytebuf.writeInt(pointer.mimeType.code.toInt)
    _bytebuf.writeInt(pointer.length)
    releaseBuf(_bytebuf)
  }

  def decodeBlobPointer(byteBuf: ByteBuf): BlobPointer = {
    val blobId: BlobId = BlobId.fromPlainId(byteBuf.readLong())
    val mimeType: MimeType = MimeTypeFactory.fromCode(byteBuf.readInt())
    val length: Int = byteBuf.readInt()
    BlobPointer(blobId, mimeType, length)
  }
}
