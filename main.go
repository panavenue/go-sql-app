package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/cloudsqlconn"
	cloudmetric "github.com/GoogleCloudPlatform/opentelemetry-operations-go/exporter/metric"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
)

var (
	dialerId     string
	dialerIdOnce sync.Once
)

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	log.Printf("Environment variable %s not set, using fallback: %s", key, fallback)
	return fallback
}

func getDialerId() string {
	dialerIdOnce.Do(func() {
		hostname := os.Getenv("HOSTNAME")
		if hostname == "" {
			var err error
			hostname, err = os.Hostname()
			if err != nil {
				hostname = "unknown"
			}
		}
		// Create a reasonably unique ID for this dialer instance.
		dialerId = fmt.Sprintf("%s-%d", hostname, time.Now().UnixNano())
		log.Printf("Generated Dialer ID: %s", dialerId)
	})
	return dialerId
}

// parseInstanceConnectionName extracts project, region, and instance from the connection name.
// Example: "my-project:us-central1:my-instance"
func parseInstanceConnectionName(connectionName string) (project, region, instance string, err error) {
	parts := strings.Split(connectionName, ":")
	if len(parts) != 3 {
		return "", "", "", fmt.Errorf("invalid instance connection name format, expected 'project:region:instance', got %s", connectionName)
	}
	return parts[0], parts[1], parts[2], nil
}

// main is the entry point of the application.
func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds | log.Lshortfile)
	log.Println("Application starting...")

	// Read database connection details from environment variables.
	// Provide fallbacks for local testing.
	var (
		dbUser                 = getEnv("DB_USER", "default-user")
		dbPwd                  = getEnv("DB_PASS", "default-pass")
		dbName                 = getEnv("DB_NAME", "default-db")
		instanceConnectionName = getEnv("INSTANCE_CONNECTION_NAME", "jinphou-playground:us-central1:my-instance") // REPLACE with your actual instance
		usePrivate             = os.Getenv("PRIVATE_IP")                                                          // e.g. 'true'
	)

	if instanceConnectionName == "" {
		log.Fatal("INSTANCE_CONNECTION_NAME environment variable not set")
	}

	projectID, region, instanceName, err := parseInstanceConnectionName(instanceConnectionName)
	if err != nil {
		log.Fatalf("failed to parse INSTANCE_CONNECTION_NAME: %v", err)
	}
	log.Printf("Configured for Project: %s, Region: %s, Instance: %s", projectID, region, instanceName)

	ctx := context.Background()

	// ===================================================================
	// START: METRICS EXPORTER CONFIGURATION
	// ===================================================================

	// Create an OpenTelemetry Resource with attributes named EXACTLY
	// like the Monitored Resource labels required by WithMonitoredResourceDescription.
	res, err := resource.New(ctx,
		resource.WithAttributes(
			attribute.String("project_id", projectID),
			attribute.String("database_id", instanceName), // Cloud SQL Instance Name
			attribute.String("region", region),
		),
		resource.WithSchemaURL(semconv.SchemaURL),
	)
	if err != nil {
		log.Fatalf("failed to create resource: %v", err)
	}
	log.Printf("OpenTelemetry Resource created: %v", res.Attributes())

	// Create a new metric exporter for Google Cloud Monitoring.
	log.Println("Creating Google Cloud Monitoring exporter...")
	googleExporter, err := cloudmetric.New(
		cloudmetric.WithProjectID(projectID),
		cloudmetric.WithMonitoredResourceDescription("cloudsql_database", []string{"project_id", "database_id", "region"}),
		// To get more logs, you might need to configure client options for the underlying gRPC client.
		// cloudmetric.WithMonitoringClientOptions(apioption.WithEndpoint("monitoring.googleapis.com:443"), grpc.WithChainUnaryInterceptor(yourLoggingInterceptor)),
	)
	if err != nil {
		log.Fatalf("failed to create google cloud exporter: %v", err)
	}
	log.Println("Google Cloud Monitoring exporter created.")

	// Create a new metric exporter for Prometheus.
	prometheusExporter, err := prometheus.New(prometheus.WithoutScopeInfo())
	if err != nil {
		log.Fatalf("failed to create prometheus exporter: %v", err)
	}

	// A MeterProvider is a factory for creating Meters.
	log.Println("Creating MeterProvider...")
	provider := sdk.NewMeterProvider(
		sdk.WithReader(sdk.NewPeriodicReader(googleExporter, sdk.WithInterval(15*time.Second))), // Log export interval
		sdk.WithReader(prometheusExporter),
		sdk.WithResource(res), // Associate the resource with the provider.
	)
	log.Println("MeterProvider created.")
	defer func() {
		log.Println("Shutting down meter provider...")
		if err := provider.Shutdown(ctx); err != nil {
			log.Printf("Failed to shutdown meter provider: %v", err)
		}
		log.Println("Meter provider shut down.")
	}()

	// A Meter is used to create instruments for recording metrics.
	meter := provider.Meter("cloudsql.googleapis.com")

	// ===================================================================
	// END: METRICS EXPORTER CONFIGURATION
	// ===================================================================

	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Println("Prometheus metrics server running on :9091")
		if err := http.ListenAndServe(":9091", nil); err != nil {
			log.Fatalf("failed to start prometheus metrics server: %v", err)
		}
	}()

	d, err := cloudsqlconn.NewDialer(context.Background())
	if err != nil {
		log.Fatalf("cloudsqlconn.NewDialer: %v", err)
	}
	defer d.Close()

	var opts []cloudsqlconn.DialOption
	if usePrivate != "" {
		opts = append(opts, cloudsqlconn.WithPrivateIP())
	}

	dsn := fmt.Sprintf("user=%s password=%s dbname=%s", dbUser, dbPwd, dbName)
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		log.Fatalf("pgx.ParseConfig: %v", err)
	}

	config.DialFunc = func(ctx context.Context, network, instance string) (net.Conn, error) {
		return d.Dial(ctx, instanceConnectionName, opts...)
	}

	db, err := sql.Open("pgx", stdlib.RegisterConnConfig(config))
	if err != nil {
		log.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	// Create an observable gauge metric to record the number of open connections.
	log.Println("Creating observable gauge...")
	_, err = meter.Int64ObservableGauge(
		"open_connections", // Appended to "cloudsql.googleapis.com"
		metric.WithDescription("Number of open connections per language connector and dialerId."),
		// metric.WithUnit("1"),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			stats := db.Stats()
			metricLabels := []attribute.KeyValue{
				attribute.String("language", "Go"),
				attribute.String("dialer_id", getDialerId()),
			}
			log.Printf("Callback: Observing OpenConnections: %d, Metric Labels: %v", stats.OpenConnections, metricLabels)
			o.Observe(int64(stats.OpenConnections), metric.WithAttributes(metricLabels...))
			return nil
		}),
	)
	if err != nil {
		log.Fatalf("failed to create observable gauge: %v", err)
	}
	log.Println("Observable gauge created.")

	log.Println("Pinging database...")
	if err := db.PingContext(context.Background()); err != nil {
		log.Printf("WARNING: failed to ping database: %v", err)
	} else {
		log.Println("Successfully pinged the database!")
	}

	log.Println("Application is now running and exporting metrics...")

	// Keep the application running.
	select {}
}
