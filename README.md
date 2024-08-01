# PandaDB-0.5

## What is PandaDB?
PandaDB is a cloud native graph database. PandaDB aims to provide the graph data management.

### Requirement
```markdown
todo：finish this part please
scala == 2.12.4
jdk == 11 (set language level = 8)
mvn 
```




## Installation
### Build the PandaDB and run the test cases.
```bash
cd <$project-path>
mvn clean install test
```
### build server-side distribution zip package
```bash
cd packaging
mvn clean package -P server-unix-dist 
```
this command will create `pandadb-server-<version>.tar.gz` in `target` directory.
### build server-side all-in-one jar package
```bash
cd packaging
mvn clean package -P server-jar
```
this command will create `pandadb-server-all-in-one-<version>.jar` in `target` directory.

## Quick start PandaDB Server
1. Download the release xxx.tar.gz
2. Unpack `pandadb-server-<version>.tar.gz` in your local directory,e.g. /usr/local/.
   ```bash
   tar -zxvf pandadb-server-<version>.tar.gz
   cd /usr/local/pandadb-server-<version>
   ```
3. Modify the conf file(give example)
4. Start the server/start the embedded pandadb
   ```bash
   bin/pandadb console: start a PandaDB server
   bin/pandadb start: start a PandaDB silently
   ```
5. Connect to PandaDB Server
   ```scala
   import org.grapheco.pandadb.client.Client
   val client: PandaClient = new PandaClient(host, port)
   ```

## Configuration
Modify the configuration file
1. set datapath to `dataPath` (use absolute path.)
2. set HTTP connector port to `port` (default is 7680)
3. set server port (default is 7600)