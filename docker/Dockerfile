# One image for every container: Hadoop (HDFS and YARN) plus Spark.
# Apache's own Hadoop images are Intel-only, so this uses the official release for each processor type.
FROM eclipse-temurin:11-jre-jammy AS java11

FROM apache/spark:4.0.5-scala2.13-java17-ubuntu
USER root

# Hadoop 3.4 daemons run on Java 11; Spark 4 needs the Java 17 already in the base image.
COPY --from=java11 /opt/java/openjdk /opt/java/11

ARG TARGETARCH
ARG HADOOP=3.4.3
RUN set -eu; \
    case "$TARGETARCH" in \
      arm64) f=hadoop-$HADOOP-aarch64; sum=2f5c1719b801eedecc5bbed0d4c6d61d7c4850dbb5944fb79da24474f694cb5d0f00b07d1b54cade83f6ca492e1697225f47737cc1a4478ca04102062cf314d5 ;; \
      amd64) f=hadoop-$HADOOP;         sum=e25be7e57b4d3c5bfe83895844321a21d6cf7331266d524d8983c27cf484e576c3d79b3b60d590f8cddecf16229d0e232de2491b1b61b362ee7d67072c7290e1 ;; \
      *) echo "unsupported processor: $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    wget -q --tries=3 -O /tmp/h.tgz "https://dlcdn.apache.org/hadoop/common/hadoop-$HADOOP/$f.tar.gz" \
      || wget -q -O /tmp/h.tgz "https://archive.apache.org/dist/hadoop/common/hadoop-$HADOOP/$f.tar.gz"; \
    echo "$sum  /tmp/h.tgz" | sha512sum -c -; \
    mkdir /opt/hadoop; \
    tar -xzf /tmp/h.tgz -C /opt/hadoop --strip-components=1 --exclude='*/share/doc' --exclude='*/share/hadoop/tools'; \
    rm /tmp/h.tgz

ENV HADOOP_HOME=/opt/hadoop HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/opt/hadoop/bin:/opt/spark/bin:$PATH
COPY conf/core-site.xml conf/hdfs-site.xml conf/yarn-site.xml conf/capacity-scheduler.xml /opt/hadoop/etc/hadoop/
COPY conf/spark-defaults.conf /opt/spark/conf/
COPY start.sh /start.sh
RUN printf '%s\n' 'export JAVA_HOME=/opt/java/11' 'export HADOOP_HEAPSIZE_MAX=256m' \
      'export HADOOP_ROOT_LOGGER=WARN,console' >> /opt/hadoop/etc/hadoop/hadoop-env.sh; chmod +x /start.sh
WORKDIR /work
ENTRYPOINT ["/start.sh"]
