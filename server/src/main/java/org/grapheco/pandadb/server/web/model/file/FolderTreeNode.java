package org.grapheco.pandadb.server.web.model.file;

import lombok.Data;

import java.util.ArrayList;
import java.util.List;

@Data
public class FolderTreeNode {
    // 文件夹名或文件名
    private String label;

    private String id;

    // true代表是文件, false代表是文件夹
    private boolean isFile;

    private boolean show = false;

    private List<FolderTreeNode> children;

    public FolderTreeNode(String label, boolean isFile, String id) {
        this.label = label;
        this.isFile = isFile;
        this.id = id;
        this.children = new ArrayList<>();
    }

}

