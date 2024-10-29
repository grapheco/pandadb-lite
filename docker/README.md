# Docker Files for PandaDB Services

## Download pandadb-server-0.5.0
[下载 pandadb-server-0.5.0-unix.tar.gz](https://github.com/grapheco/pandadb-lite/releases/download/v0.5.0/pandadb-server-0.5.0-unix.tar.gz)

## Build Docker Image
```bash
docker build -t pandadb-server:0.5.1 ${DockerFilePath}
```

## build Container
```bash
docker run --name pandadb -v 宿主机数据集目录:/pandadb-server-0.5.1/data/graph.db  -p 7600:7600 -p 7680:7680 -d pandadb-server:0.5.1
```



