# The Flink job of the Kafka path: Flink 2.3 with target/sensorgrid-flink.jar in usrlib,
# run in application mode (the job's main() runs in the JobManager; see
# docker-compose.yml and k8s/overlays/kafka).
#   docker build -t sensorgrid-flink -f flink/Dockerfile .
# From the repository root: the job packages the Avro schemas in schemas/.
# Keep FLINK_IMAGE's version in step with flink.version in pom.xml.
ARG MAVEN_IMAGE=maven:3.10.3-eclipse-temurin-21
ARG FLINK_IMAGE=flink:2.3.1-java21

FROM --platform=$BUILDPLATFORM ${MAVEN_IMAGE} AS build
WORKDIR /src/flink
COPY flink/pom.xml ./
RUN mvn -B -q dependency:go-offline
COPY schemas /src/schemas
COPY flink/src ./src
# Tests run in CI (mvn verify); the image build only packages.
RUN mvn -B -q -DskipTests package

FROM ${FLINK_IMAGE}
COPY --from=build --chown=flink:flink /src/flink/target/sensorgrid-flink.jar /opt/flink/usrlib/sensorgrid-flink.jar
# Checkpoints and HA metadata (a volume in compose, a PVC in k8s), owned by the image's
# flink user so a fresh Docker volume is writable.
USER root
RUN mkdir -p /flink-data && chown flink:flink /flink-data
# uid 9999 by number: Kubernetes can only enforce runAsNonRoot on a numeric UID.
USER 9999:9999
