FROM maven:3.9-eclipse-temurin-11 AS build

WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn package -DskipTests

FROM flink:1.18-scala_2.12-java11

WORKDIR /opt/flink
COPY --from=build /build/target/investment-cep-engine.jar /opt/flink/usrlib/investment-cep-engine.jar

ENTRYPOINT ["/bin/bash", "-c", "until flink list -m ${FLINK_JOBMANAGER:-flink-jobmanager:8081} >/dev/null 2>&1; do echo \"Aguardando Flink JobManager...\"; sleep 5; done; flink run -m ${FLINK_JOBMANAGER:-flink-jobmanager:8081} -c br.unifei.sd.CEPEngine /opt/flink/usrlib/investment-cep-engine.jar; tail -f /dev/null"]
