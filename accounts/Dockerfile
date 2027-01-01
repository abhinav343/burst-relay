FROM maven:3-eclipse-temurin-25-alpine AS build
WORKDIR /src
COPY pom.xml ./
COPY src ./src
RUN mvn --batch-mode --no-transfer-progress package -DskipTests

FROM eclipse-temurin:25-jre-alpine
RUN adduser -D -H accounts
USER accounts
COPY --from=build /src/target/accounts.jar /accounts.jar
ARG VERSION=dev
ENV VERSION=$VERSION
# The server is small. If it runs out of memory, it is better to start again than to limp on.
ENTRYPOINT ["java", "-Xmx192m", "-XX:+UseSerialGC", "-XX:+ExitOnOutOfMemoryError", "-jar", "/accounts.jar"]
