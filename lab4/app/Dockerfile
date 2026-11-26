FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q package -DskipTests

FROM eclipse-temurin:17-jre
RUN apt-get update \
 && apt-get install -y --no-install-recommends procps \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/target/app.jar /app/app.jar
COPY --from=build /src/target/lib /app/lib
COPY run.sh /app/run.sh
RUN chmod +x /app/run.sh && mkdir -p /var/lib/kafka-streams
ENV JAVA_OPTS="-Xmx256m"
