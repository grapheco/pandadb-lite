package org.grapheco.pandadb.raft

import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import org.grapheco.pandadb.util.{Logging, ThreadPoolProvider}

class PandaRpcServer(bindPort: Int) extends Logging{
  private val _port: Int = bindPort
  private val executors = ThreadPoolProvider.cachedThreadPoolContext(7)
  private val _rpcServerBuilder: NettyServerBuilder = NettyServerBuilder.forPort(_port)
    .maxInboundMessageSize(1024 * 1024 * 1024)
    .executor(executors)
    .addService(RaftServiceImpl)
  private val _rpcServer: Server = _rpcServerBuilder.build()

  def start(): Unit = {
    _rpcServer.start()
    logger.info(s"${RaftServiceImpl.raftNode.id} RpcServer enabled on 0.0.0.0:${_port}")
    RaftServiceImpl.raftNode.start()
  }

  def close(): Unit = {
    RaftServiceImpl.raftNode.stop()
    _rpcServer.shutdown()
    logger.info(s"${RaftServiceImpl.raftNode.id} RpcServer close")
  }
}
