FROM eclipse-temurin:11-jre-jammy
RUN apt-get update && apt-get install -y --no-install-recommends python3 curl procps && rm -rf /var/lib/apt/lists/* && ln -s /usr/bin/python3 /usr/local/bin/python
ARG HADOOP_VERSION=3.4.1
RUN for u in \
      https://dlcdn.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
      https://downloads.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
      https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz ; do \
      curl -fsSL --retry 3 --retry-all-errors --connect-timeout 20 -o /tmp/hadoop.tgz "$u" && tar tzf /tmp/hadoop.tgz >/dev/null && break; \
      rm -f /tmp/hadoop.tgz; \
    done \
 && tar xz -C /opt -f /tmp/hadoop.tgz \
 && mv /opt/hadoop-${HADOOP_VERSION} /opt/hadoop \
 && rm /tmp/hadoop.tgz
ENV HADOOP_HOME=/opt/hadoop
ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV PATH=$PATH:/opt/hadoop/bin
COPY core-site.xml hdfs-site.xml mapred-site.xml /opt/hadoop/etc/hadoop/
COPY entrypoint.sh /entrypoint.sh
RUN sed -i 's/\r$//' /entrypoint.sh && chmod +x /entrypoint.sh
EXPOSE 9870 9000
ENTRYPOINT ["/entrypoint.sh"]
