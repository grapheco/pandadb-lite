# PandaDB-0.4

## What is PandaDB?
PandaDB is a cloud native graph database. PandaDB aims to provide the graph data management.

## How to use PandaDB
1. Download the release xxx.tar.gz
2. tar xvzf
3. modify the conf file(give example)
4. start the server/start the embedded pandadb
5. how to connect to it

## Building PandaDB

```bash
mvn clean install -Dmaven.test.skip=true
```

## Running the Test 
```bash
mvn clean install test
```

## Installation

### build server-side distribution zip package
```bash
cd packaging
mvn clean package -Pserver-unix-dist 
```
this command will create `pandadb-server-<version>.tar.gz` in `target` directory.
### build server-side all-in-one jar package
```bash
cd packaging
mvn clean package -Pserver-jar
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
5. Connect PandaDB
   ```scala
   val client: PandaClient = new PandaClient(host, port)
   ```

## Configuration
todo: add details.

Modify the configuration file
1. set datapath to `dataPath`
2. set HTTP Connector Port to `port`
