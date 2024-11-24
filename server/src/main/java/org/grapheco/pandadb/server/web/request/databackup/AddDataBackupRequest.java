package org.grapheco.pandadb.server.web.request.databackup;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.job.DataBackupJob;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackupDTO;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.job.DataBackupJob;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackupDTO;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum;
import org.grapheco.pandadb.server.web.job.DataBackupJob;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackupDTO;

import java.util.HashMap;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.enums.DatabaseTaskStatusEnum.WAIT;

/**
 * @author tmf
 * @description:
 * @date 2024-11-20
 */
@BaseRequest(
        uri = "/dataBackup",
        method = BaseHttpType.POST,
        description = "新增手动数据备份"
)
public class AddDataBackupRequest extends AbstractRequest<DataBackupDTO,Void> {
    @Override
    public Class<DataBackupDTO> getRequestDataClass()  {
        return DataBackupDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, DataBackupDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 解析节点
        String nodeIp = requestBodyData.getNodeIp();
        String[] parts = nodeIp.split("_");
        String ipAndPort = parts[0] + "_" + parts[1];

        // 构建Key
        final String key = ipAndPort + "_" + KeyUtil.createKey();
        Integer type = requestBodyData.getType();
        if(StrUtil.isBlank(requestBodyData.getPlanRunTime())) requestBodyData.setExecuteImmediately(true);

        // 封装持久化数据
        long currentTime = System.currentTimeMillis();
        DataBackup item = new DataBackup();
        item.setKey(key);
        item.setTaskName(requestBodyData.getTaskName());
        item.setType(type);
        item.setProgress(0);
        long timestamp = requestBodyData.isExecuteImmediately() ? currentTime : Long.parseLong(requestBodyData.getPlanRunTime());
        item.setPlanRunTime(String.valueOf(timestamp));
        item.setRemark(requestBodyData.getRemark());
        item.setStatus(DatabaseTaskStatusEnum.WAIT.getValue());
        item.setNodeIp(nodeIp);
        item.setCreateTime(String.valueOf(currentTime));
        item.setUpdateTime(String.valueOf(currentTime));

        // 保存
        dbService.save(DATA_BACKUP_CATALOG, key, item);

        // 执行定时备份任务
        handleDataBackupTask(key, timestamp);

        return ResultData.success();
    }

    private void handleDataBackupTask(String key, long timestamp) {
        Map<String, Object> params = new HashMap<>();
        params.put("key", key);

        QuartzUtil.addOnceJob(key, params, timestamp, DataBackupJob.class);
    }
}
