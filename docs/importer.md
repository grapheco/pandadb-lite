# Importer
## Import command
```bash
 pandadb-import import    [--db-path=<db-path>]
                          [--nodes=<"file1,file2,...">]
                          [--relationships=<"file1,file2,...">]
                          [--advanced-mode[=<true|false: default false>]]
                          [--nodeDBPath=<nodeDBPath: set when advanced-mode is true>]
                          [--nodeLabelDBPath=<nodeLabelDBPath: set when advanced-mode is true>]
                          [--relationDBPath=<relationDBPath: set when advanced-mode is true>]
                          [--inRelationDBPath=<inRelationDBPath: set when advanced-mode is true>]
                          [--relationTypeDBPath=<relationTypeDBPath: set when advanced-mode is true>]
                          [--outRelationDBPath=<outRelationDBPath: set when advanced-mode is true>]                          
                          [--rocksConf=<rocksConf: contain default conf>]
                          [--delimiter=<delimiter-character: default ",">]
                          [--array-delimiter=<array-delimiter-character: default "|">]
```
## create csv
<ul>
<li>:ID field is necessary in node files</li>
<li>REL_ID and :TYPE fields are necessary in relationship files</li>
</ul>


## How to use the importer
1. Download the release xxx.tar.gz
2. Unpack `pandadb-server-<version>.tar.gz` in your local directory,e.g. /usr/local/.
   ```bash
   tar -zxvf pandadb-server-<version>.tar.gz
   cd /usr/local/pandadb-server-<version>
   ```
3. Modify the conf file(give example)
4. execute the import command
   ```bash
   bin/pandadb-import import --db-path=<db-path> --nodes=<"file1,file2,...">...
   ```
ensure the dbServer closed before executing the import command.

you can use `https://github.com/tianyao-0315/PyUtils/blob/main/PandaDBImporterCmd.py` to generate parameters of the import command.
   ```bash
  python PandaDBImporterCmd.py [dirPath of the source data] 
                             [dirPath of the dbName] 
                             [dbnName]
   ```
e.g. 
   ```bash
  python3 PandaDBImporterCmd1.py /home/tianyao/pandadb/csvData /data/pandadb graph.db
   ```
remark：csvData must contain two folders named nodes and relations.
result as following:
```bash
--db-path=/data/pandadb/graph.db --nodes="/home/tianyao/pandadb/csvData/nodes/comment.csv,/home/tianyao/pandadb/csvData/nodes/person1.csv" --relationships="/home/tianyao/pandadb/csvData/relations/comment_hasCreator_person1.csv" --delimeter="|" --array-delimeter=";"
```