package org.grapheco.pandadb.server.web.task;

import cn.hutool.core.util.RandomUtil;
import org.apache.log4j.Logger;
import org.grapheco.pandadb.PandaInstanceContext;
import org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum;
import org.grapheco.pandadb.util.Logging;

import java.net.InetAddress;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.*;
import static org.grapheco.pandadb.server.web.enums.SystemStatusTypeEnum.ONLINE;

/**
 * @author tmf
 * @description:
 * @date 2024-10-14
 */
@BaseTask("databaseDetailTask")
public class DatabaseDetailTask implements TaskService {
    private static final long DELAY = 2;

    private static final TimeUnit UNIT = TimeUnit.MINUTES;

    @Override
    public ScheduledFuture<?> start(DBService db) {
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(5);

        return scheduler.scheduleWithFixedDelay(() -> {
            try {
                logger.debug("获取数据库信息情况...");

                // 获取当前系统IP
                String ipAddress = InetAddress.getLocalHost().getHostAddress();
                String searchKey = ipAddress + "_" + PandaInstanceContext.getWebPort();

                // 获取当前系统IP+端口号对应的 ip_port_uuid,当作存储其他数据的key
                String key = "";
                Object existKey = db.get(DATABASE_NODE_CATALOG, searchKey);
                if (existKey == null) {
                    key = ipAddress + "_" + PandaInstanceContext.getWebPort() + "_" + KeyUtil.createKey();
                    db.save(DATABASE_NODE_CATALOG, searchKey, key);
                }else {
                    key = existKey.toString();
                }

                // 数据库节点状态
                db.save(DATABASE_STATUS_CATALOG, key, SystemStatusTypeEnum.ONLINE.getValue());

                // 运行时间
                Long oldTime = db.get(DATABASE_RUNTIME_CATALOG, key, Long.class);
                if(oldTime == null) {
                    db.save(DATABASE_RUNTIME_CATALOG, key, 0L);
                }else {
                    db.save(DATABASE_RUNTIME_CATALOG, key, oldTime + UNIT.toMillis(DELAY));
                }

                // TODO 读写速率数据写入实现,暂用测试数据
                testData(key, db);
            }catch (Exception e) {
                e.printStackTrace();
            }
        }, 0 ,DELAY, UNIT);
    }

    private void testData(String key, DBService db) {
        handleRead(key, db);
        handleWrite(key, db);
    }

    private void handleRead(String key, DBService db) {
        int speed = RandomUtil.randomInt(1000, 2000);
        db.saveWithTimeSerial(DATABASE_READ_CATALOG, key, String.valueOf(speed), Instant.now());
    }

    private void handleWrite(String key, DBService db) {
        int speed = RandomUtil.randomInt(1000, 2000);
        db.saveWithTimeSerial(DATABASE_WRITE_CATALOG, key, String.valueOf(speed), Instant.now());
    }

    private Logger logger = Logger.getLogger(this.getClass());
}
