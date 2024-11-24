package org.grapheco.pandadb.server.web.request.file;

import io.netty.handler.codec.http.FullHttpRequest;
import org.grapheco.pandadb.server.web.core.db.DBService;
import org.grapheco.pandadb.server.web.core.db.KeyUtil;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.core.request.*;
import org.grapheco.pandadb.server.web.model.file.FolderTreeNode;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.grapheco.pandadb.server.web.constant.FileConstant.FILE_PATH;
import static org.grapheco.pandadb.server.web.constant.FileConstant.MAX_DEPTH;

/**
 * @author tmf
 * @description:
 * @date 2024-10-25
 */
@BaseRequest(
        uri = "/file/folderTree",
        method = BaseHttpType.GET,
        description = "文件夹树形结构"
)
public class FolderTreeRequest extends AbstractRequest<Void, List<FolderTreeNode>> {
    @Override
    public Class<Void> getRequestDataClass() {
        return Void.class;
    }

    @Override
    public ResultData<List<FolderTreeNode>> businessHandle(Map<String, String> requestRowData, Void requestBodyData, FullHttpRequest request, DBService dbService, boolean isPage, BasePage page) {
        // 如果静态文件夹不存在则创建
        File file = new File(FILE_PATH);
        if(!file.exists()){
            file.mkdirs();
        }

        // 获取文件树
        List<FolderTreeNode> result = buildTree(FILE_PATH);

        return ResultData.success(result);
    }

    private List<FolderTreeNode> buildTree(String folderPath) {
        File rootFolder = new File(folderPath);
        if (!rootFolder.exists() || !rootFolder.isDirectory()) {
            throw new ServiceException("文件路径不存在或当前路径是文件");
        }

        int depth = 0;
        List<FolderTreeNode> tree = new ArrayList<>();
        buildTreeRecursively(rootFolder, tree, depth);

        return tree;
    }

    private void buildTreeRecursively(File folder, List<FolderTreeNode> tree, int depth) {
        if(depth > MAX_DEPTH){
            throw new ServiceException("检索文件夹层次超过最大限制");
        }

        File[] files = folder.listFiles();
        if (files == null) {
            return;
        }

        for (File file : files) {
            FolderTreeNode node = new FolderTreeNode(file.getName(), file.isFile(), KeyUtil.createKey());
            tree.add(node);

            if (file.isDirectory()) {
                node.setFile(false);
                List<FolderTreeNode> subTree = new ArrayList<>();
                buildTreeRecursively(file, subTree, depth + 1);
                node.setChildren(subTree);
            }
        }
    }
}
