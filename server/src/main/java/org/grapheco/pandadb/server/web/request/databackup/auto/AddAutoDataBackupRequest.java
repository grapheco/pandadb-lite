package org.grapheco.pandadb.server.web.request.databackup.auto;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.quartz.QuartzUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.job.DataBackupAutoJob;
import org.grapheco.pandadb.server.web.model.databackup.AutoDataBackup;

import java.util.HashMap;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATABASE_AUTO_BACKUP_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-11-20
 */
@BaseRequest(
        uri = "/dataBackup/auto",
        method = BaseHttpType.POST,
        description = "新增自动数据备份"
)
public class AddAutoDataBackupRequest extends AbstractRequest<AutoDataBackup, Void> {
    @Override
    public Class<AutoDataBackup> getRequestDataClass() {
        return AutoDataBackup.class;
    }

    @Override
    public ResultData<Void> businessHandle(Map<String, String> requestRowData, AutoDataBackup requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 校验CRON
        QuartzUtil.validateCron(requestBodyData.getCron());

        // 解析节点
        String nodeIp = requestBodyData.getNodeIp();
        String[] parts = nodeIp.split("_");
        String ipAndPort = parts[0] + "_" + parts[1];
        // 构建Key
        final String key = "auto_" + ipAndPort + "_" + KeyUtil.createKey();

        // 封装持久化数据
        requestBodyData.setKey(key);
        requestBodyData.setCreateTime(String.valueOf(System.currentTimeMillis()));

        // 保存
        dbService.save(DATABASE_AUTO_BACKUP_CATALOG, key, requestBodyData);

        if(requestBodyData.getStatus() == 0) return ResultData.success();

        // 执行自动定时备份任务
        Map<String, Object> params = new HashMap<>();
        params.put("key", key);
        QuartzUtil.addCronJob(key, params, requestBodyData.getCron(), DataBackupAutoJob.class);

        return ResultData.success();
    }



}
