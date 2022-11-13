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
mvn clean compile install
```

## Running the Test 
```bash
mvn clean install test
```

## Installation
build startup jar package
```bash
mvn clean package
```
this command will create `server-<version>.jar` in `./server/target` directory.

start PandaDB Server
```bash
java -cp server-<version>.jar org.grapheco.pandadb.server.PandaDBStarter
```

## Configuration
todo: add details.

Modify the configuration file
1. set datapath to `dataPath`
2. set HTTP Connector Port to `port`
