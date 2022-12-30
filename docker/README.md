# Docker Files for PandaDB Services

## Build Docker Image
```bash
docker build -t pandadb-server:0.4.5 ${DockerFilePath}
```

## build Container
```bash
docker run -itd -p 7600:7600 -v ${pandadbDataPath}:${the data panth set in pandadb.properties} pandadb-server:0.4 sh
docker exec -it ${containerId}  sh
```

## install PandaDB server
```bash
java -cp pandadb-server-all-in-one-0.4.5.jar org.grapheco.pandadb.server.PandaDBStarter  pandadb.properties &
```


