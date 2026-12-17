#!/bin/bash
set -eu
export JAVA_HOME=/ref/jre/jdk4py/java-runtime
export HADOOP_HOME=/ref/hadoop-3.4.1
export HIVE_HOME=/ref/apache-hive-4.2.1-bin
export HIVE_CONF_DIR=/work/conf
export HIVESERVER2_PID_DIR=/tmp
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_CLIENT_OPTS="-Xmx3g -Duser.timezone=UTC"
export HADOOP_HEAPSIZE=3072
export HADOOP_CLASSPATH="/ref/tez/*:/ref/tez/lib/*"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HIVE_HOME/bin:$PATH"
mkdir -p conf warehouse scratch local
chmod 1777 scratch
cat >conf/hive-site.xml <<'EOF'
<configuration>
<property><name>hive.execution.engine</name><value>mr</value></property>
<property><name>mapreduce.framework.name</name><value>local</value></property>
<property><name>fs.defaultFS</name><value>file:///</value></property>
<property><name>hive.server2.authentication</name><value>NOSASL</value></property>
<property><name>hive.server2.thrift.bind.host</name><value>127.0.0.1</value></property>
<property><name>hive.server2.thrift.port</name><value>10000</value></property>
<property><name>hive.server2.enable.doAs</name><value>false</value></property>
<property><name>hive.server2.webui.port</name><value>0</value></property>
<property><name>hive.metastore.uris</name><value></value></property>
<property><name>hive.metastore.warehouse.dir</name><value>file:///work/warehouse</value></property>
<property><name>javax.jdo.option.ConnectionURL</name><value>jdbc:derby:;databaseName=/work/db;create=true</value></property>
<property><name>hive.exec.scratchdir</name><value>file:///work/scratch</value></property>
<property><name>hive.exec.local.scratchdir</name><value>/work/local</value></property>
<property><name>hive.exec.submit.local.task.via.child</name><value>false</value></property>
<property><name>hive.query.results.cache.enabled</name><value>false</value></property>
<property><name>hive.server2.max.start.attempts</name><value>1</value></property>
<property><name>hive.server2.logging.operation.enabled</name><value>false</value></property>
<property><name>hive.server2.tez.initialize.default.sessions</name><value>false</value></property>
<property><name>tez.local.mode</name><value>true</value></property>
</configuration>
EOF
if [ ! -f schema.ready ]; then
  "$HIVE_HOME/bin/schematool" -dbType derby -initOrUpgradeSchema
  touch schema.ready
fi
exec "$HIVE_HOME/bin/hive" --skiphadoopversion --skiphbasecp --service hiveserver2
