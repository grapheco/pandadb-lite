package org.grapheco.pandadb.server.web.job;

import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.TaskResult;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.TaskResult;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.quartz.*;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.TaskResult;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum.*;

/**
 * @author tmf
 * @description:
 * @date 2024-11-20
 */
public class DataBackupJob implements InterruptableJob {
    private static boolean INTERRUP = false;

    @Override
    public void execute(JobExecutionContext jobExecutionContext) throws JobExecutionException {
        JobDataMap jobDataMap = jobExecutionContext.getJobDetail().getJobDataMap();
        String key = jobDataMap.getString("key");
        DBService dbService = (DBService) jobDataMap.get("dbService");

        DataBackup item = dbService.get(DATA_BACKUP_CATALOG, key, DataBackup.class);
        if(item == null) return;

        // 更改为运行中
        item.setStatus(DatabaseTaskStatusEnum.RUNNING.getValue());
        dbService.save(DATA_BACKUP_CATALOG, key, item);

        // 执行对应的任务
        TaskResult taskResult = new TaskResult();
        Integer type = item.getType();
        if(DataTaskTypeEnum.INCREMENTAL.getType().equals(type)){
            taskResult = dbService.incrementalBackup(item.getKey());
        }else if(DataTaskTypeEnum.FULL.getType().equals(type)){
            taskResult = dbService.fullBackup(item.getKey());
        }else {
            taskResult.setSuccess(false);
            taskResult.setErrorMessage("type not exist");
        }

        // 处理中断
        if(INTERRUP){
            item.setStatus(DatabaseTaskStatusEnum.STOP.getValue());
            dbService.save(DATA_BACKUP_CATALOG, key, item);
            return;
        }

        waitTime(dbService, item, key);

        // 处理运行结果
        if(taskResult.isSuccess()){
            item.setProgress(100);
            item.setStatus(DatabaseTaskStatusEnum.FINISH.getValue());
            item.setBackupPath(taskResult.getBackupPath());
            item.setBackupVersion(taskResult.getVersion());

            dbService.save(DATA_BACKUP_CATALOG, key, item);
        }else {
            item.setStatus(DatabaseTaskStatusEnum.ERROR.getValue());
            item.setErrorMessage(taskResult.getErrorMessage());

            dbService.save(DATA_BACKUP_CATALOG, key, item);
        }
    }

    @Override
    public void interrupt() throws UnableToInterruptJobException {
        System.out.println("interrupt...");
        INTERRUP = true;
    }

    private void waitTime(DBService dbService, DataBackup item, String key){//todo use true process
        try {
            item.setProgress(10);
            dbService.save(DATA_BACKUP_CATALOG, key, item);
            Thread.sleep(1000 * 3);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
