package org.grapheco.pandadb.server.web.request.databackup;

import cn.hutool.core.util.StrUtil;
import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackupQuery;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackupQuery;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.databackup.DataBackup;
import org.grapheco.pandadb.server.web.model.databackup.DataBackupQuery;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.grapheco.pandadb.server.web.constant.CatalogConstant.DATA_BACKUP_CATALOG;

/**
 * @author tmf
 * @description:
 * @date 2024-09-25
 */

@BaseRequest(
        uri = "/dataBackup/page",
        method = BaseHttpType.POST,
        description = "分页查询数据备份"
)
public class GetDataBackupRequest extends AbstractRequest<DataBackupQuery, List<DataBackup>> {
    @Override
    public Class<DataBackupQuery> getRequestDataClass() {
        return DataBackupQuery.class;
    }

    @Override
    public ResultData<List<DataBackup>> businessHandle(Map<String, String> requestRowData, DataBackupQuery requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        List<DataBackup> result = new ArrayList<>();
        final String key = requestBodyData.getKey();

        Map<String, DataBackup> dataMaps = dbService.gets(DATA_BACKUP_CATALOG, DataBackup.class);

        if(dataMaps.isEmpty()) {
           return ResultData.successPage(result, page.getPageSize(), page.getCurrentPage());
        }

        if(StrUtil.isNotBlank(key)){
            result.add(dataMaps.get(key));
            return ResultData.successPage(result, page.getPageSize(), page.getCurrentPage());
        }

        // 查询并创建时间倒叙
        List<DataBackup> sortList = dataMaps.values().stream()
                .sorted(Comparator.comparingLong(DataBackup::createTimeAsLong).reversed())
                .collect(Collectors.toList());

        result.addAll(sortList);

        return ResultData.successPage(result, page.getPageSize(), page.getCurrentPage());
    }
}
