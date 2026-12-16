# One image recipe for every .NET host: --build-arg PROJECT=<project name>
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG PROJECT
WORKDIR /src
COPY global.json Directory.Build.props Directory.Packages.props ./
COPY src/ src/
# embedded into KafkaPilot.McpServer as MCP resources
COPY docs/rules.md docs/kafka-operations.md docs/
RUN dotnet publish "src/$PROJECT/$PROJECT.csproj" -c Release -o /app \
    && printf 'exec dotnet /app/%s.dll "$@"\n' "$PROJECT" > /app/run.sh

FROM mcr.microsoft.com/dotnet/aspnet:11.0
WORKDIR /app
COPY --from=build /app .
USER $APP_UID
ENTRYPOINT ["sh", "/app/run.sh"]
