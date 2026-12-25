FROM apache/spark:4.0.5-scala2.13-java21-python3-ubuntu
ENV MAVEN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.12.0/iceberg-spark-runtime-4.0_2.13-1.12.0.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/io/openlineage/openlineage-spark_2.13/1.56.0/openlineage-spark_2.13-1.56.0.jar /opt/spark/jars/
COPY spark-defaults.conf /opt/spark/conf/
