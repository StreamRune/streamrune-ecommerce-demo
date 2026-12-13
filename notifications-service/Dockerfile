# Pre-built application: run ./gradlew :notifications-service:quarkusBuild locally first, then
# docker compose build copies the result. This avoids needing the StreamRune framework source
# inside the Docker build context.
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY notifications-service/build/quarkus-app/ ./
# The SQLite file lives on the notifications-data volume, mounted here.
ENV APP_SQLITE_PATH=/data/notifications.db
EXPOSE 8090
ENTRYPOINT ["java", "--enable-preview", "--enable-native-access=ALL-UNNAMED", "-jar", "quarkus-run.jar"]
