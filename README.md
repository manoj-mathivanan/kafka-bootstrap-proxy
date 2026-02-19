# Kafka Bootstrap Service

A Java-based HTTP proxy service for monitoring Kafka bootstrap calls. This application listens to all types of HTTP requests and logs the URL, HTTP method, and incoming payload.

## Features

- Accepts all HTTP methods (GET, POST, PUT, DELETE, PATCH, OPTIONS, HEAD)
- Logs request details including URL, method, headers, and payload
- Configured to accept all SSL certificates (for development/testing)
- Built with Spring Boot 3.2.2
- Java 17+

## Prerequisites

- Java 17 or higher
- Maven 3.6+

## Building the Application

```bash
mvn clean package
```

## Running the Application

```bash
mvn spring-boot:run
```

Or run the JAR directly:

```bash
java -jar target/kafka-bootstrap-service-1.0.0-SNAPSHOT.jar
```

The service will start on port **8080** by default.

## Testing

Send any HTTP request to the service:

```bash
# GET request
curl http://localhost:8080/test

# POST request with JSON payload
curl -X POST http://localhost:8080/api/data \
  -H "Content-Type: application/json" \
  -d '{"key":"value"}'

# PUT request
curl -X PUT http://localhost:8080/update \
  -H "Content-Type: application/json" \
  -d '{"id":1,"status":"updated"}'
```

## Configuration

Edit `src/main/resources/application.properties` to change:
- Server port: `server.port=8080`
- Logging level: `logging.level.com.kafka.bootstrap=INFO`

## Security Warning

⚠️ **This application is configured to accept all SSL certificates. This is intended for development and testing only. DO NOT use in production environments!**

## Next Steps

- Implement actual proxy functionality to forward requests to Kafka
- Add request filtering and routing logic
- Implement proper SSL certificate validation for production
- Add authentication and authorization
