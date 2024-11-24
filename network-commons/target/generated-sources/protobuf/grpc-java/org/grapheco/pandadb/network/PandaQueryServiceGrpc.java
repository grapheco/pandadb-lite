package org.grapheco.pandadb.network;

import static io.grpc.stub.ClientCalls.asyncUnaryCall;
import static io.grpc.stub.ClientCalls.asyncServerStreamingCall;
import static io.grpc.stub.ClientCalls.asyncClientStreamingCall;
import static io.grpc.stub.ClientCalls.asyncBidiStreamingCall;
import static io.grpc.stub.ClientCalls.blockingUnaryCall;
import static io.grpc.stub.ClientCalls.blockingServerStreamingCall;
import static io.grpc.stub.ClientCalls.futureUnaryCall;
import static io.grpc.MethodDescriptor.generateFullMethodName;
import static io.grpc.stub.ServerCalls.asyncUnaryCall;
import static io.grpc.stub.ServerCalls.asyncServerStreamingCall;
import static io.grpc.stub.ServerCalls.asyncClientStreamingCall;
import static io.grpc.stub.ServerCalls.asyncBidiStreamingCall;
import static io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall;
import static io.grpc.stub.ServerCalls.asyncUnimplementedStreamingCall;

/**
 */
@javax.annotation.Generated(
    value = "by gRPC proto compiler (version 1.0.0)",
    comments = "Source: query.proto")
public class PandaQueryServiceGrpc {

  private PandaQueryServiceGrpc() {}

  public static final String SERVICE_NAME = "org.grapheco.pandadb.network.PandaQueryService";

  // Static method descriptors that strictly reflect the proto.
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.AuthRequest,
      org.grapheco.pandadb.network.Query.AuthResponse> METHOD_AUTH =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "auth"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.AuthRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.AuthResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.createUserRequest,
      org.grapheco.pandadb.network.Query.createUserResponse> METHOD_CREATE_USER =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "createUser"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.createUserRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.createUserResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.createDBRequest,
      org.grapheco.pandadb.network.Query.createDBResponse> METHOD_CREATE_DB =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "createDB"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.createDBRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.createDBResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.listDBRequest,
      org.grapheco.pandadb.network.Query.listDBResponse> METHOD_LIST_DB =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "listDB"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.listDBRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.listDBResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.grantPrivilegeRequest,
      org.grapheco.pandadb.network.Query.grantPrivilegeResponse> METHOD_GRANT_PRIVILEGE =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "grantPrivilege"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.grantPrivilegeRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.grantPrivilegeResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.revokePrivilegeRequest,
      org.grapheco.pandadb.network.Query.revokePrivilegeResponse> METHOD_REVOKE_PRIVILEGE =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "revokePrivilege"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.revokePrivilegeRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.revokePrivilegeResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.UseDBRequest,
      org.grapheco.pandadb.network.Query.UseDBResponse> METHOD_USE_DB =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "useDB"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.UseDBRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.UseDBResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.QueryRequest,
      org.grapheco.pandadb.network.Query.QueryResponse> METHOD_QUERY =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.SERVER_STREAMING,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "Query"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.QueryRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.QueryResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.JSQueryRequest,
      org.grapheco.pandadb.network.Query.QueryJsonResponse> METHOD_QUERY_WITH_JSON =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.SERVER_STREAMING,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "QueryWithJson"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.JSQueryRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.QueryJsonResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.HeartbeatRequest,
      org.grapheco.pandadb.network.Query.TransactionId> METHOD_BEGIN_TRANSACTION =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "beginTransaction"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.HeartbeatRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.TransactionId.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.QueryRequestWithId,
      org.grapheco.pandadb.network.Query.QueryResponse> METHOD_QUERY_WITH_TRANSACTION_ID =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.SERVER_STREAMING,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "QueryWithTransactionId"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.QueryRequestWithId.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.QueryResponse.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.TransactionId,
      org.grapheco.pandadb.network.Query.Empty> METHOD_COMMIT =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "commit"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.TransactionId.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.Empty.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.TransactionId,
      org.grapheco.pandadb.network.Query.Empty> METHOD_ROLLBACK =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "rollback"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.TransactionId.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.Empty.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.TransactionCloseRequest,
      org.grapheco.pandadb.network.Query.Empty> METHOD_CLOSE =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "close"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.TransactionCloseRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.Empty.getDefaultInstance()));
  @io.grpc.ExperimentalApi("https://github.com/grpc/grpc-java/issues/1901")
  public static final io.grpc.MethodDescriptor<org.grapheco.pandadb.network.Query.HeartbeatRequest,
      org.grapheco.pandadb.network.Query.HeartbeatResponse> METHOD_SEND_HEARTBEAT =
      io.grpc.MethodDescriptor.create(
          io.grpc.MethodDescriptor.MethodType.UNARY,
          generateFullMethodName(
              "org.grapheco.pandadb.network.PandaQueryService", "SendHeartbeat"),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.HeartbeatRequest.getDefaultInstance()),
          io.grpc.protobuf.ProtoUtils.marshaller(org.grapheco.pandadb.network.Query.HeartbeatResponse.getDefaultInstance()));

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static PandaQueryServiceStub newStub(io.grpc.Channel channel) {
    return new PandaQueryServiceStub(channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static PandaQueryServiceBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    return new PandaQueryServiceBlockingStub(channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary and streaming output calls on the service
   */
  public static PandaQueryServiceFutureStub newFutureStub(
      io.grpc.Channel channel) {
    return new PandaQueryServiceFutureStub(channel);
  }

  /**
   */
  public static abstract class PandaQueryServiceImplBase implements io.grpc.BindableService {

    /**
     */
    public void auth(org.grapheco.pandadb.network.Query.AuthRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.AuthResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_AUTH, responseObserver);
    }

    /**
     */
    public void createUser(org.grapheco.pandadb.network.Query.createUserRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.createUserResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_CREATE_USER, responseObserver);
    }

    /**
     */
    public void createDB(org.grapheco.pandadb.network.Query.createDBRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.createDBResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_CREATE_DB, responseObserver);
    }

    /**
     */
    public void listDB(org.grapheco.pandadb.network.Query.listDBRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.listDBResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_LIST_DB, responseObserver);
    }

    /**
     */
    public void grantPrivilege(org.grapheco.pandadb.network.Query.grantPrivilegeRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.grantPrivilegeResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_GRANT_PRIVILEGE, responseObserver);
    }

    /**
     */
    public void revokePrivilege(org.grapheco.pandadb.network.Query.revokePrivilegeRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.revokePrivilegeResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_REVOKE_PRIVILEGE, responseObserver);
    }

    /**
     */
    public void useDB(org.grapheco.pandadb.network.Query.UseDBRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.UseDBResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_USE_DB, responseObserver);
    }

    /**
     */
    public void query(org.grapheco.pandadb.network.Query.QueryRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_QUERY, responseObserver);
    }

    /**
     */
    public void queryWithJson(org.grapheco.pandadb.network.Query.JSQueryRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryJsonResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_QUERY_WITH_JSON, responseObserver);
    }

    /**
     */
    public void beginTransaction(org.grapheco.pandadb.network.Query.HeartbeatRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.TransactionId> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_BEGIN_TRANSACTION, responseObserver);
    }

    /**
     */
    public void queryWithTransactionId(org.grapheco.pandadb.network.Query.QueryRequestWithId request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_QUERY_WITH_TRANSACTION_ID, responseObserver);
    }

    /**
     */
    public void commit(org.grapheco.pandadb.network.Query.TransactionId request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_COMMIT, responseObserver);
    }

    /**
     */
    public void rollback(org.grapheco.pandadb.network.Query.TransactionId request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_ROLLBACK, responseObserver);
    }

    /**
     */
    public void close(org.grapheco.pandadb.network.Query.TransactionCloseRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_CLOSE, responseObserver);
    }

    /**
     */
    public void sendHeartbeat(org.grapheco.pandadb.network.Query.HeartbeatRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.HeartbeatResponse> responseObserver) {
      asyncUnimplementedUnaryCall(METHOD_SEND_HEARTBEAT, responseObserver);
    }

    @java.lang.Override public io.grpc.ServerServiceDefinition bindService() {
      return io.grpc.ServerServiceDefinition.builder(getServiceDescriptor())
          .addMethod(
            METHOD_AUTH,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.AuthRequest,
                org.grapheco.pandadb.network.Query.AuthResponse>(
                  this, METHODID_AUTH)))
          .addMethod(
            METHOD_CREATE_USER,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.createUserRequest,
                org.grapheco.pandadb.network.Query.createUserResponse>(
                  this, METHODID_CREATE_USER)))
          .addMethod(
            METHOD_CREATE_DB,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.createDBRequest,
                org.grapheco.pandadb.network.Query.createDBResponse>(
                  this, METHODID_CREATE_DB)))
          .addMethod(
            METHOD_LIST_DB,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.listDBRequest,
                org.grapheco.pandadb.network.Query.listDBResponse>(
                  this, METHODID_LIST_DB)))
          .addMethod(
            METHOD_GRANT_PRIVILEGE,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.grantPrivilegeRequest,
                org.grapheco.pandadb.network.Query.grantPrivilegeResponse>(
                  this, METHODID_GRANT_PRIVILEGE)))
          .addMethod(
            METHOD_REVOKE_PRIVILEGE,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.revokePrivilegeRequest,
                org.grapheco.pandadb.network.Query.revokePrivilegeResponse>(
                  this, METHODID_REVOKE_PRIVILEGE)))
          .addMethod(
            METHOD_USE_DB,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.UseDBRequest,
                org.grapheco.pandadb.network.Query.UseDBResponse>(
                  this, METHODID_USE_DB)))
          .addMethod(
            METHOD_QUERY,
            asyncServerStreamingCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.QueryRequest,
                org.grapheco.pandadb.network.Query.QueryResponse>(
                  this, METHODID_QUERY)))
          .addMethod(
            METHOD_QUERY_WITH_JSON,
            asyncServerStreamingCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.JSQueryRequest,
                org.grapheco.pandadb.network.Query.QueryJsonResponse>(
                  this, METHODID_QUERY_WITH_JSON)))
          .addMethod(
            METHOD_BEGIN_TRANSACTION,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.HeartbeatRequest,
                org.grapheco.pandadb.network.Query.TransactionId>(
                  this, METHODID_BEGIN_TRANSACTION)))
          .addMethod(
            METHOD_QUERY_WITH_TRANSACTION_ID,
            asyncServerStreamingCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.QueryRequestWithId,
                org.grapheco.pandadb.network.Query.QueryResponse>(
                  this, METHODID_QUERY_WITH_TRANSACTION_ID)))
          .addMethod(
            METHOD_COMMIT,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.TransactionId,
                org.grapheco.pandadb.network.Query.Empty>(
                  this, METHODID_COMMIT)))
          .addMethod(
            METHOD_ROLLBACK,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.TransactionId,
                org.grapheco.pandadb.network.Query.Empty>(
                  this, METHODID_ROLLBACK)))
          .addMethod(
            METHOD_CLOSE,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.TransactionCloseRequest,
                org.grapheco.pandadb.network.Query.Empty>(
                  this, METHODID_CLOSE)))
          .addMethod(
            METHOD_SEND_HEARTBEAT,
            asyncUnaryCall(
              new MethodHandlers<
                org.grapheco.pandadb.network.Query.HeartbeatRequest,
                org.grapheco.pandadb.network.Query.HeartbeatResponse>(
                  this, METHODID_SEND_HEARTBEAT)))
          .build();
    }
  }

  /**
   */
  public static final class PandaQueryServiceStub extends io.grpc.stub.AbstractStub<PandaQueryServiceStub> {
    private PandaQueryServiceStub(io.grpc.Channel channel) {
      super(channel);
    }

    private PandaQueryServiceStub(io.grpc.Channel channel,
        io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected PandaQueryServiceStub build(io.grpc.Channel channel,
        io.grpc.CallOptions callOptions) {
      return new PandaQueryServiceStub(channel, callOptions);
    }

    /**
     */
    public void auth(org.grapheco.pandadb.network.Query.AuthRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.AuthResponse> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_AUTH, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void createUser(org.grapheco.pandadb.network.Query.createUserRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.createUserResponse> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_CREATE_USER, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void createDB(org.grapheco.pandadb.network.Query.createDBRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.createDBResponse> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_CREATE_DB, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void listDB(org.grapheco.pandadb.network.Query.listDBRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.listDBResponse> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_LIST_DB, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void grantPrivilege(org.grapheco.pandadb.network.Query.grantPrivilegeRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.grantPrivilegeResponse> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_GRANT_PRIVILEGE, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void revokePrivilege(org.grapheco.pandadb.network.Query.revokePrivilegeRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.revokePrivilegeResponse> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_REVOKE_PRIVILEGE, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void useDB(org.grapheco.pandadb.network.Query.UseDBRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.UseDBResponse> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_USE_DB, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void query(org.grapheco.pandadb.network.Query.QueryRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryResponse> responseObserver) {
      asyncServerStreamingCall(
          getChannel().newCall(METHOD_QUERY, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void queryWithJson(org.grapheco.pandadb.network.Query.JSQueryRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryJsonResponse> responseObserver) {
      asyncServerStreamingCall(
          getChannel().newCall(METHOD_QUERY_WITH_JSON, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void beginTransaction(org.grapheco.pandadb.network.Query.HeartbeatRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.TransactionId> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_BEGIN_TRANSACTION, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void queryWithTransactionId(org.grapheco.pandadb.network.Query.QueryRequestWithId request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryResponse> responseObserver) {
      asyncServerStreamingCall(
          getChannel().newCall(METHOD_QUERY_WITH_TRANSACTION_ID, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void commit(org.grapheco.pandadb.network.Query.TransactionId request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_COMMIT, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void rollback(org.grapheco.pandadb.network.Query.TransactionId request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_ROLLBACK, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void close(org.grapheco.pandadb.network.Query.TransactionCloseRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_CLOSE, getCallOptions()), request, responseObserver);
    }

    /**
     */
    public void sendHeartbeat(org.grapheco.pandadb.network.Query.HeartbeatRequest request,
        io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.HeartbeatResponse> responseObserver) {
      asyncUnaryCall(
          getChannel().newCall(METHOD_SEND_HEARTBEAT, getCallOptions()), request, responseObserver);
    }
  }

  /**
   */
  public static final class PandaQueryServiceBlockingStub extends io.grpc.stub.AbstractStub<PandaQueryServiceBlockingStub> {
    private PandaQueryServiceBlockingStub(io.grpc.Channel channel) {
      super(channel);
    }

    private PandaQueryServiceBlockingStub(io.grpc.Channel channel,
        io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected PandaQueryServiceBlockingStub build(io.grpc.Channel channel,
        io.grpc.CallOptions callOptions) {
      return new PandaQueryServiceBlockingStub(channel, callOptions);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.AuthResponse auth(org.grapheco.pandadb.network.Query.AuthRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_AUTH, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.createUserResponse createUser(org.grapheco.pandadb.network.Query.createUserRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_CREATE_USER, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.createDBResponse createDB(org.grapheco.pandadb.network.Query.createDBRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_CREATE_DB, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.listDBResponse listDB(org.grapheco.pandadb.network.Query.listDBRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_LIST_DB, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.grantPrivilegeResponse grantPrivilege(org.grapheco.pandadb.network.Query.grantPrivilegeRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_GRANT_PRIVILEGE, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.revokePrivilegeResponse revokePrivilege(org.grapheco.pandadb.network.Query.revokePrivilegeRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_REVOKE_PRIVILEGE, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.UseDBResponse useDB(org.grapheco.pandadb.network.Query.UseDBRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_USE_DB, getCallOptions(), request);
    }

    /**
     */
    public java.util.Iterator<org.grapheco.pandadb.network.Query.QueryResponse> query(
        org.grapheco.pandadb.network.Query.QueryRequest request) {
      return blockingServerStreamingCall(
          getChannel(), METHOD_QUERY, getCallOptions(), request);
    }

    /**
     */
    public java.util.Iterator<org.grapheco.pandadb.network.Query.QueryJsonResponse> queryWithJson(
        org.grapheco.pandadb.network.Query.JSQueryRequest request) {
      return blockingServerStreamingCall(
          getChannel(), METHOD_QUERY_WITH_JSON, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.TransactionId beginTransaction(org.grapheco.pandadb.network.Query.HeartbeatRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_BEGIN_TRANSACTION, getCallOptions(), request);
    }

    /**
     */
    public java.util.Iterator<org.grapheco.pandadb.network.Query.QueryResponse> queryWithTransactionId(
        org.grapheco.pandadb.network.Query.QueryRequestWithId request) {
      return blockingServerStreamingCall(
          getChannel(), METHOD_QUERY_WITH_TRANSACTION_ID, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.Empty commit(org.grapheco.pandadb.network.Query.TransactionId request) {
      return blockingUnaryCall(
          getChannel(), METHOD_COMMIT, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.Empty rollback(org.grapheco.pandadb.network.Query.TransactionId request) {
      return blockingUnaryCall(
          getChannel(), METHOD_ROLLBACK, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.Empty close(org.grapheco.pandadb.network.Query.TransactionCloseRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_CLOSE, getCallOptions(), request);
    }

    /**
     */
    public org.grapheco.pandadb.network.Query.HeartbeatResponse sendHeartbeat(org.grapheco.pandadb.network.Query.HeartbeatRequest request) {
      return blockingUnaryCall(
          getChannel(), METHOD_SEND_HEARTBEAT, getCallOptions(), request);
    }
  }

  /**
   */
  public static final class PandaQueryServiceFutureStub extends io.grpc.stub.AbstractStub<PandaQueryServiceFutureStub> {
    private PandaQueryServiceFutureStub(io.grpc.Channel channel) {
      super(channel);
    }

    private PandaQueryServiceFutureStub(io.grpc.Channel channel,
        io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected PandaQueryServiceFutureStub build(io.grpc.Channel channel,
        io.grpc.CallOptions callOptions) {
      return new PandaQueryServiceFutureStub(channel, callOptions);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.AuthResponse> auth(
        org.grapheco.pandadb.network.Query.AuthRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_AUTH, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.createUserResponse> createUser(
        org.grapheco.pandadb.network.Query.createUserRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_CREATE_USER, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.createDBResponse> createDB(
        org.grapheco.pandadb.network.Query.createDBRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_CREATE_DB, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.listDBResponse> listDB(
        org.grapheco.pandadb.network.Query.listDBRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_LIST_DB, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.grantPrivilegeResponse> grantPrivilege(
        org.grapheco.pandadb.network.Query.grantPrivilegeRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_GRANT_PRIVILEGE, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.revokePrivilegeResponse> revokePrivilege(
        org.grapheco.pandadb.network.Query.revokePrivilegeRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_REVOKE_PRIVILEGE, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.UseDBResponse> useDB(
        org.grapheco.pandadb.network.Query.UseDBRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_USE_DB, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.TransactionId> beginTransaction(
        org.grapheco.pandadb.network.Query.HeartbeatRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_BEGIN_TRANSACTION, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.Empty> commit(
        org.grapheco.pandadb.network.Query.TransactionId request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_COMMIT, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.Empty> rollback(
        org.grapheco.pandadb.network.Query.TransactionId request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_ROLLBACK, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.Empty> close(
        org.grapheco.pandadb.network.Query.TransactionCloseRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_CLOSE, getCallOptions()), request);
    }

    /**
     */
    public com.google.common.util.concurrent.ListenableFuture<org.grapheco.pandadb.network.Query.HeartbeatResponse> sendHeartbeat(
        org.grapheco.pandadb.network.Query.HeartbeatRequest request) {
      return futureUnaryCall(
          getChannel().newCall(METHOD_SEND_HEARTBEAT, getCallOptions()), request);
    }
  }

  private static final int METHODID_AUTH = 0;
  private static final int METHODID_CREATE_USER = 1;
  private static final int METHODID_CREATE_DB = 2;
  private static final int METHODID_LIST_DB = 3;
  private static final int METHODID_GRANT_PRIVILEGE = 4;
  private static final int METHODID_REVOKE_PRIVILEGE = 5;
  private static final int METHODID_USE_DB = 6;
  private static final int METHODID_QUERY = 7;
  private static final int METHODID_QUERY_WITH_JSON = 8;
  private static final int METHODID_BEGIN_TRANSACTION = 9;
  private static final int METHODID_QUERY_WITH_TRANSACTION_ID = 10;
  private static final int METHODID_COMMIT = 11;
  private static final int METHODID_ROLLBACK = 12;
  private static final int METHODID_CLOSE = 13;
  private static final int METHODID_SEND_HEARTBEAT = 14;

  private static class MethodHandlers<Req, Resp> implements
      io.grpc.stub.ServerCalls.UnaryMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ServerStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ClientStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.BidiStreamingMethod<Req, Resp> {
    private final PandaQueryServiceImplBase serviceImpl;
    private final int methodId;

    public MethodHandlers(PandaQueryServiceImplBase serviceImpl, int methodId) {
      this.serviceImpl = serviceImpl;
      this.methodId = methodId;
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public void invoke(Req request, io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        case METHODID_AUTH:
          serviceImpl.auth((org.grapheco.pandadb.network.Query.AuthRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.AuthResponse>) responseObserver);
          break;
        case METHODID_CREATE_USER:
          serviceImpl.createUser((org.grapheco.pandadb.network.Query.createUserRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.createUserResponse>) responseObserver);
          break;
        case METHODID_CREATE_DB:
          serviceImpl.createDB((org.grapheco.pandadb.network.Query.createDBRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.createDBResponse>) responseObserver);
          break;
        case METHODID_LIST_DB:
          serviceImpl.listDB((org.grapheco.pandadb.network.Query.listDBRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.listDBResponse>) responseObserver);
          break;
        case METHODID_GRANT_PRIVILEGE:
          serviceImpl.grantPrivilege((org.grapheco.pandadb.network.Query.grantPrivilegeRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.grantPrivilegeResponse>) responseObserver);
          break;
        case METHODID_REVOKE_PRIVILEGE:
          serviceImpl.revokePrivilege((org.grapheco.pandadb.network.Query.revokePrivilegeRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.revokePrivilegeResponse>) responseObserver);
          break;
        case METHODID_USE_DB:
          serviceImpl.useDB((org.grapheco.pandadb.network.Query.UseDBRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.UseDBResponse>) responseObserver);
          break;
        case METHODID_QUERY:
          serviceImpl.query((org.grapheco.pandadb.network.Query.QueryRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryResponse>) responseObserver);
          break;
        case METHODID_QUERY_WITH_JSON:
          serviceImpl.queryWithJson((org.grapheco.pandadb.network.Query.JSQueryRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryJsonResponse>) responseObserver);
          break;
        case METHODID_BEGIN_TRANSACTION:
          serviceImpl.beginTransaction((org.grapheco.pandadb.network.Query.HeartbeatRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.TransactionId>) responseObserver);
          break;
        case METHODID_QUERY_WITH_TRANSACTION_ID:
          serviceImpl.queryWithTransactionId((org.grapheco.pandadb.network.Query.QueryRequestWithId) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.QueryResponse>) responseObserver);
          break;
        case METHODID_COMMIT:
          serviceImpl.commit((org.grapheco.pandadb.network.Query.TransactionId) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty>) responseObserver);
          break;
        case METHODID_ROLLBACK:
          serviceImpl.rollback((org.grapheco.pandadb.network.Query.TransactionId) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty>) responseObserver);
          break;
        case METHODID_CLOSE:
          serviceImpl.close((org.grapheco.pandadb.network.Query.TransactionCloseRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.Empty>) responseObserver);
          break;
        case METHODID_SEND_HEARTBEAT:
          serviceImpl.sendHeartbeat((org.grapheco.pandadb.network.Query.HeartbeatRequest) request,
              (io.grpc.stub.StreamObserver<org.grapheco.pandadb.network.Query.HeartbeatResponse>) responseObserver);
          break;
        default:
          throw new AssertionError();
      }
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public io.grpc.stub.StreamObserver<Req> invoke(
        io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        default:
          throw new AssertionError();
      }
    }
  }

  public static io.grpc.ServiceDescriptor getServiceDescriptor() {
    return new io.grpc.ServiceDescriptor(SERVICE_NAME,
        METHOD_AUTH,
        METHOD_CREATE_USER,
        METHOD_CREATE_DB,
        METHOD_LIST_DB,
        METHOD_GRANT_PRIVILEGE,
        METHOD_REVOKE_PRIVILEGE,
        METHOD_USE_DB,
        METHOD_QUERY,
        METHOD_QUERY_WITH_JSON,
        METHOD_BEGIN_TRANSACTION,
        METHOD_QUERY_WITH_TRANSACTION_ID,
        METHOD_COMMIT,
        METHOD_ROLLBACK,
        METHOD_CLOSE,
        METHOD_SEND_HEARTBEAT);
  }

}
