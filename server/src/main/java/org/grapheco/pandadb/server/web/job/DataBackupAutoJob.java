package org.grapheco.pandadb.server.web.job;

import org.apache.log4j.Logger;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.db.TaskResult;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.quartz.*;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.enums.DataTaskTypeEnum;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATABASE_AUTO_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum.*;

/**
 * @author tmf
 * @description:
 * @date 2024-11-21
 */
public class DataBackupAutoJob implements InterruptableJob {
    private static boolean INTERRUP = false;

    private Logger logger = Logger.getLogger(this.getClass());

    @Override
    public void interrupt() throws UnableToInterruptJobException {
        System.out.println("interrupt...");
        INTERRUP = true;
    }

    @Override
    public void execute(JobExecutionContext jobExecutionContext) throws JobExecutionException {
        JobDataMap jobDataMap = jobExecutionContext.getJobDetail().getJobDataMap();
        String key = jobDataMap.getString("key");
        DBService dbService = (DBService) jobDataMap.get("dbService");

        AutoDataBackup item = dbService.get(DATABASE_AUTO_BACKUP_CATALOG, key, AutoDataBackup.class);
        if(item == null) return;

        DataBackup dataBackup = createDataBackup(item, dbService);

        handleDataBackup(dataBackup, dbService);

    }

    private void handleDataBackup(DataBackup item, DBService dbService) {
        String key = item.getKey();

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

    private DataBackup createDataBackup(AutoDataBackup autoDataBackup, DBService dbService) {
        // 解析节点
        String nodeIp = autoDataBackup.getNodeIp();
        String[] parts = nodeIp.split("_");
        String ipAndPort = parts[0] + "_" + parts[1];

        // 构建Key
        final String key = ipAndPort + "_" + KeyUtil.createKey();

        // 封装持久化数据
        DataBackup item = new DataBackup();
        long now = System.currentTimeMillis();
        item.setKey(key);
        item.setTaskName("自动备份任务--" + autoDataBackup.getTaskName());
        item.setType(autoDataBackup.getType());
        item.setProgress(0);
        item.setPlanRunTime(String.valueOf(now));
        item.setRemark(autoDataBackup.getRemark());
        item.setStatus(DatabaseTaskStatusEnum.WAIT.getValue());
        item.setNodeIp(nodeIp);
        item.setCreateTime(String.valueOf(now));
        item.setUpdateTime(String.valueOf(now));

        dbService.save(DATA_BACKUP_CATALOG, key, item);

        return item;
    }

    private void waitTime(DBService dbService, DataBackup item, String key){
        try {
            item.setProgress(10);
            dbService.save(DATA_BACKUP_CATALOG, key, item);
            Thread.sleep(1000 * 3);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
