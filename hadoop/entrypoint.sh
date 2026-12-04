#!/bin/bash
mkdir -p /hdfs/name /hdfs/data
if [ ! -d /hdfs/name/current ]; then
  hdfs namenode -format -nonInteractive
fi
hdfs namenode &
hdfs datanode &
wait -n
