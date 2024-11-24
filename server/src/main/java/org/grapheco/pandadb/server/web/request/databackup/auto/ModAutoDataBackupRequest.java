package org.grapheco.pandadb.server.web.request.databackup.auto;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.job.DataBackupAutoJob;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.job.DataBackupAutoJob;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.job.DataBackupAutoJob;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;

import java.util.HashMap;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATABASE_AUTO_BACKUP_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-09-27
 */
@BaseRequest(
        uri = "/dataBackup/auto",
        method = BaseHttpType.PUT,
        description = "修改自动数据备份任务"
)
public class ModAutoDataBackupRequest extends AbstractRequest<AutoDataBackup, Void> {
    @Override
    public Class<AutoDataBackup> getRequestDataClass() {
        return AutoDataBackup.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, AutoDataBackup requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        final String key = requestBodyData.getKey();
        if(StrUtil.isBlank(key)) throw new ServiceException("Key不能为空");

        // 校验CRON
        QuartzUtil.validateCron(requestBodyData.getCron());

        AutoDataBackup item = dbService.get(DATABASE_AUTO_BACKUP_CATALOG, key, AutoDataBackup.class);

        if(item == null) {
            throw new ServiceException("自动备份任务不存在");
        }


        // 封装
        if(StrUtil.isNotBlank(requestBodyData.getTaskName()))  item.setTaskName(requestBodyData.getTaskName());
        if(StrUtil.isNotBlank(requestBodyData.getCron())) item.setCron(requestBodyData.getCron());
        if(StrUtil.isNotBlank(requestBodyData.getRemark())) item.setRemark(requestBodyData.getRemark());
        if(StrUtil.isNotBlank(requestBodyData.getNodeIp())) item.setNodeIp(requestBodyData.getNodeIp());
        if(requestBodyData.getType() != null) item.setType(requestBodyData.getType());
        item.setStatus(requestBodyData.getStatus());
        item.setUpdateTime(String.valueOf(System.currentTimeMillis()));

        // 解析节点信息
        String nodeIp = requestBodyData.getNodeIp();
        String[] parts = nodeIp.split("_");
        String ipAndPort = parts[0] + "_" + parts[1];

        // 由于key有部分参数构成，所以需要判断key是否发生了变化
        if (key.startsWith(ipAndPort)) {
            // 如果key没有发生变化直接保存
            dbService.save(DATABASE_AUTO_BACKUP_CATALOG, key, item);
        }
        else {
            // 构建新key并保存
            dbService.delete(DATABASE_AUTO_BACKUP_CATALOG, key);
            String newKey = ipAndPort + "_" + KeyUtil.createKey();
            item.setKey(newKey);
            dbService.save(DATABASE_AUTO_BACKUP_CATALOG, newKey, item);
        }

        // 删除原有定时任务
        QuartzUtil.deleteJob(item.getKey());
        if(requestBodyData.getStatus() == 0) return ResultData.success();

        // 添加新任务
        Map<String, Object> params = new HashMap<>();
        params.put("key", key);
        QuartzUtil.addCronJob(key, params, requestBodyData.getCron(), DataBackupAutoJob.class);

        return ResultData.success();
    }

}
