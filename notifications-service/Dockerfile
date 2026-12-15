# Pre-built application: run ./gradlew :notifications-service:quarkusBuild locally first, then
# docker compose build copies the result. The image holds no JDK build tools and downloads no
# dependencies a second time.
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY notifications-service/build/quarkus-app/ ./
# The SQLite file lives on the notifications-data volume, mounted here.
ENV APP_SQLITE_PATH=/data/notifications.db
EXPOSE 8090
ENTRYPOINT ["java", "--enable-preview", "--enable-native-access=ALL-UNNAMED", "-jar", "quarkus-run.jar"]
