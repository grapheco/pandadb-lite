# Docker Files for PandaDB Services

## Download pandadb-server-0.4.7
[下载 pandadb-server-0.4.7-unix.tar.gz](https://github.com/grapheco/pandadb-lite/releases/download/v0.4.7-20240410/pandadb-server-0.4.7-unix.tar.gz)

## Build Docker Image
```bash
docker build -t pandadb-server:0.4.7 ${DockerFilePath}
```

## build Container
```bash
docker run --name pandadb -v 宿主机数据集目录:/graph.db  -p 7600:7600  -d pandadb-server:0.4.7
```



