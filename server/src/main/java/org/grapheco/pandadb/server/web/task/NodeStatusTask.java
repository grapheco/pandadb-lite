package org.grapheco.pandadb.server.web.task;

import cn.hutool.core.util.StrUtil;
import org.apache.log4j.Logger;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum;
import org.grapheco.pandadb.server.web.utils.SSHLinuxUtils;
import org.grapheco.pandadb.server.web.utils.SshConnection;
import org.grapheco.pandadb.server.web.utils.SshResponse;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.utils.SSHLinuxUtils;
import org.grapheco.pandadb.server.web.utils.SshConnection;
import org.grapheco.pandadb.server.web.utils.SshResponse;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum;
import org.grapheco.pandadb.server.web.utils.SSHLinuxUtils;
import org.grapheco.pandadb.server.web.utils.SshConnection;
import org.grapheco.pandadb.server.web.utils.SshResponse;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.*;
import static org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum.OFFLINE;

/**
 * @author tmf
 * @description:
 * @date 2024-10-16
 */
@BaseTask("nodeStatusTask")
public class NodeStatusTask implements TaskService {
    private static final String CONNECT_CMD = "pwd";

    @Override
    public ScheduledFuture<?> start(DBService db) {
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);

        return scheduler.scheduleWithFixedDelay(() -> {
            try {
                logger.debug("查看系统节点健康状况");

                for (SshConnection sshConnection : getAllSystemNode()) {
                    // 获取ip对应的key
                    String ip = sshConnection.getHostname();
                    String key = db.get(SYSTEM_NODE_CATALOG, ip, String.class);

                    if(StrUtil.isBlank(key)) continue;

                    SshResponse connect = SSHLinuxUtils.runCommand(sshConnection, CONNECT_CMD, 3);

                    // 只处理连接失败的
                    if(connect == null || connect.getCode() != 0 ){
                        db.save(SYSTEM_STATUS_CATALOG, key, SystemStatusTypeEnum.OFFLINE.getValue());
                        db.saveWithTimeSerial(SYSTEM_MEMORY_CATALOG, key, "0.00", Instant.now());
                        db.saveWithTimeSerial(SYSTEM_CPU_CATALOG, key, "0.00", Instant.now());
                    }
                }
            }catch (Exception e) {
                e.printStackTrace();
            }


        }, 0, 1 , TimeUnit.MINUTES);

    }

    private List<SshConnection> getAllSystemNode(){
        return new ArrayList<>();
    }
    private Logger logger = Logger.getLogger(this.getClass());
}
