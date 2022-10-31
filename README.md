# PandaDB-Embedded 

## What is PandaDB-Embedded?
PandaDB is a cloud native graph database. PandaDB-Embedded aims to provide the graph data management. 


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
Modify the configuration file
1. set datapath to `dataPath`
2. set HTTP Connector Port to `port`
