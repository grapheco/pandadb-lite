package org.grapheco.pandadb.server.web.task;

import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.task.BaseTask;
import org.grapheco.pandadb.server.web.core.task.TaskService;
import org.grapheco.pandadb.server.web.job.DataBackupAutoJob;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;


import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATABASE_AUTO_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum.*;

/**
 * @description:
 * @author tmf
 * @date 2024-11-21
 *
 */
@BaseTask("initDataBackupTask")
public class InitDataBackupTask implements TaskService {
    @Override
    public ScheduledFuture<?> start(DBService db) {
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(5);

        return scheduler.schedule(() -> {
            // 查询所有备份
            Map<String, DataBackup> items = db.gets(DATA_BACKUP_CATALOG, DataBackup.class);
            for (String key : items.keySet()) {
                DataBackup item = items.get(key);

                // 处理等待
                if(DatabaseTaskStatusEnum.WAIT.getValue().equals(item.getStatus())){
                    long planRunTime = Long.parseLong(item.getPlanRunTime());
                    long currentTime = System.currentTimeMillis();

                    if(planRunTime < currentTime){
                        item.setStatus(DatabaseTaskStatusEnum.TIMEOUT.getValue());
                        db.save(DATA_BACKUP_CATALOG, key, item);
                    }
                }

                // 处理运行中
                if(DatabaseTaskStatusEnum.RUNNING.getValue().equals(item.getStatus())){
                    item.setStatus(DatabaseTaskStatusEnum.RUNNING_STOP.getValue());
                    db.save(DATA_BACKUP_CATALOG, key, item);
                }
            }

            // 自启动所有自动备份任务
            Map<String, AutoDataBackup> autoItems = db.gets(DATABASE_AUTO_BACKUP_CATALOG, AutoDataBackup.class);
            for (String key : autoItems.keySet()) {
                AutoDataBackup item = autoItems.get(key);

                if(item.getStatus() == 1){
                    Map<String, Object> params = new HashMap<>();
                    params.put("key", key);
                    QuartzUtil.addCronJob(key, params, item.getCron(), DataBackupAutoJob.class);
                }
            }

        }, 0, TimeUnit.SECONDS);
    }
}
