package org.grapheco.pandadb.server.web.request.databackup;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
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

import java.util.HashMap;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;
import static org.grapheco.pandadb.server.web.constant.DataBackupConstant.ALLOW_MOD_STATUS;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@BaseRequest(
        uri = "/dataBackup",
        method = BaseHttpType.PUT,
        description = "修改手动数据备份"
)
public class ModDataBackupRequest extends AbstractRequest<DataBackupDTO, Void> {
    @Override
    public Class<DataBackupDTO> getRequestDataClass() {
        return DataBackupDTO.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, DataBackupDTO requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        final String key = requestBodyData.getKey();

        DataBackup item = dbService.get(DATA_BACKUP_CATALOG, key, DataBackup.class);

        if(item == null) {
            throw new ServiceException("备份任务不存在");
        }

        if (!ALLOW_MOD_STATUS.contains(item.getStatus())) {
            throw new ServiceException("当前状态不允许修改");
        }

        // 封装
        if(StrUtil.isNotBlank(requestBodyData.getTaskName()))  item.setTaskName(requestBodyData.getTaskName());
        if(requestBodyData.getType() != null) item.setType(requestBodyData.getType());
        if( requestBodyData.isExecuteImmediately()){
            item.setPlanRunTime(String.valueOf(System.currentTimeMillis()));
        }else {
            if(StrUtil.isNotBlank(requestBodyData.getPlanRunTime())){
                item.setPlanRunTime(requestBodyData.getPlanRunTime());
            }
        }
        if(StrUtil.isNotBlank(requestBodyData.getRemark())) item.setRemark(requestBodyData.getRemark());
        if(StrUtil.isNotBlank(requestBodyData.getNodeIp())) item.setNodeIp(requestBodyData.getNodeIp());
        item.setUpdateTime(String.valueOf(System.currentTimeMillis()));

        // 解析节点信息
        String nodeIp = requestBodyData.getNodeIp();
        String[] parts = nodeIp.split("_");
        String ipAndPort = parts[0] + "_" + parts[1];

        // 由于key有部分参数构成，所以需要判断key是否发生了变化
        if (key.startsWith(ipAndPort)) {
            // 如果key没有发生变化直接保存
            dbService.save(DATA_BACKUP_CATALOG, key, item);
        }
        else {
            // 构建新key并保存
            dbService.delete(DATA_BACKUP_CATALOG, key);
            String newKey = ipAndPort + "_" + KeyUtil.createKey();
            item.setKey(newKey);
            dbService.save(DATA_BACKUP_CATALOG, newKey, item);
        }

        // 删除原有定时任务，重新添加
        QuartzUtil.deleteJob(item.getKey());
        handleDataBackupTask(item.getKey(), Long.parseLong(item.getPlanRunTime()));

        return ResultData.success();
    }

    private void handleDataBackupTask(String key, long timestamp) {
        Map<String, Object> params = new HashMap<>();
        params.put("key", key);

        QuartzUtil.addOnceJob(key, params, timestamp, DataBackupJob.class);
    }
}
