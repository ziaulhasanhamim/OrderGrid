# Multi-stage parameterized Dockerfile for any OrderGrid service.
# Example:
#   docker build --build-arg SERVICE=OrderGrid.Gateway -t ordergrid-gateway .

ARG SERVICE=OrderGrid.Host

FROM mcr.microsoft.com/dotnet/sdk:11.0 AS build
ARG SERVICE
WORKDIR /src

COPY Directory.Build.props nuget.config OrderGrid.sln ./
COPY local-packages/ ./local-packages/
COPY src/ ./src/

RUN dotnet restore "src/${SERVICE}/${SERVICE}.csproj" \
 && dotnet publish "src/${SERVICE}/${SERVICE}.csproj" -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:11.0 AS runtime
ARG SERVICE
WORKDIR /app

ENV ASPNETCORE_URLS=http://+:8080 \
    DOTNET_EnableDiagnostics=0 \
    SERVICE_NAME=${SERVICE}

COPY --from=build /app/publish ./

USER app
EXPOSE 8080

ENTRYPOINT ["sh", "-c", "exec dotnet \"${SERVICE_NAME}.dll\""]
