import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.grapheco.pandadb.network.PandaQueryServiceGrpc;
import org.grapheco.pandadb.network.Query;
import org.grapheco.pandadb.serializer.BaseSerializer$;

import java.util.Iterator;
import java.util.concurrent.TimeUnit;

/**
 * @Author: Airzihao
 * @Description:
 * @Date: Created at 20:27 2022/4/1
 * @Modified By:
 */
public class JPandaClient {
    private final ManagedChannel channel;
    private final PandaQueryServiceGrpc.PandaQueryServiceBlockingStub blockingStub;

    public JPandaClient(String host, int port){
        channel = ManagedChannelBuilder.forAddress(host, port).usePlaintext().maxInboundMessageSize(128*1024*1024).build();
        blockingStub = PandaQueryServiceGrpc.newBlockingStub(channel);
    }

    public void shutdown() throws InterruptedException {
        channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }
    public Iterator<String> query(String query){
        Query.QueryRequest request = Query.QueryRequest.newBuilder().setStatement(query).build();
        Iterator<Query.QueryResponse> response = blockingStub.query(request);
        Iterator<String> resultIter = new Iterator<String>() {
            @Override
            public boolean hasNext() {
                return response.hasNext();
            }

            @Override
            public String next() {
                return BaseSerializer$.MODULE$.decodeStringWithFlag(response.next().getResultInBytes().toByteArray());
            }
        };
        return resultIter;
    }

}
