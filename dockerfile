# build. This image has JDK 21 and Maven
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q -B dependency:go-offline     # download the jars once: Docker reuses this step while pom.xml does not change
COPY src ./src
RUN mvn -q -B compile dependency:copy-dependencies -DoutputDirectory=target/lib

# run. Only a JRE, no Maven, no source code
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/target/classes ./classes
COPY --from=build /src/target/lib ./lib
COPY cluster.docker.conf ./cluster.conf
# the node name comes from docker-compose (command: ["tripoli"]); the -D options from JAVA_TOOL_OPTIONS
ENTRYPOINT ["java", "-cp", "classes:lib/*", "gr.uop.ds.raft.Raft"]