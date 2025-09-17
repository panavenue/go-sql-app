package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"

	"cloud.google.com/go/cloudsqlconn"
	cloudmetric "github.com/GoogleCloudPlatform/opentelemetry-operations-go/exporter/metric"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	sdk "go.opentelemetry.io/otel/sdk/metric"
)

// main is the entry point of the application.
func main() {
	// Read database connection details from environment variables.
	var (
		dbUser                 = os.Getenv("DB_USER")                  // e.g. 'my-db-user'
		dbPwd                  = os.Getenv("DB_PASS")                  // e.g. 'my-db-password'
		dbName                 = os.Getenv("DB_NAME")                  // e.g. 'my-database'
		instanceConnectionName = os.Getenv("INSTANCE_CONNECTION_NAME") // e.g. 'project:region:instance'
		usePrivate             = os.Getenv("PRIVATE_IP")               // e.g. 'true'
	)

	// ===================================================================
	// START: METRICS EXPORTER CONFIGURATION
	// ===================================================================

	// Create a new metric exporter for Google Cloud Monitoring.
	googleExporter, err := cloudmetric.New(cloudmetric.WithProjectID("jinphou-playground"))
	if err != nil {
		log.Fatalf("failed to create google cloud exporter: %v", err)
	}

	// Create a new metric exporter for Prometheus.
	prometheusExporter, err := prometheus.New()
	if err != nil {
		log.Fatalf("failed to create prometheus exporter: %v", err)
	}

	// A MeterProvider is a factory for creating Meters.
	// We configure it to use our exporters, which will periodically read and export metrics.
	provider := sdk.NewMeterProvider(
		sdk.WithReader(sdk.NewPeriodicReader(googleExporter)),
		sdk.WithReader(prometheusExporter),
	)

	// A Meter is used to create instruments for recording metrics.
	meter := provider.Meter("cloud-sql-connector-samples/go-sql-app")

	// ===================================================================
	// END: METRICS EXPORTER CONFIGURATION
	// ===================================================================

	// Start an HTTP server to expose the Prometheus metrics endpoint.
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Println("Prometheus metrics server running on :2222")
		if err := http.ListenAndServe(":2222", nil); err != nil {
			log.Fatalf("failed to start prometheus metrics server: %v", err)
		}
	}()

	// Create a new Cloud SQL dialer.
	d, err := cloudsqlconn.NewDialer(context.Background())
	if err != nil {
		log.Fatalf("cloudsqlconn.NewDialer: %v", err)
	}

	// Configure dial options, such as using a private IP.
	var opts []cloudsqlconn.DialOption
	if usePrivate != "" {
		opts = append(opts, cloudsqlconn.WithPrivateIP())
	}

	// Create a DSN (Data Source Name) for the database connection.
	dsn := fmt.Sprintf("user=%s password=%s dbname=%s", dbUser, dbPwd, dbName)

	// Parse the DSN into a pgx.Config struct.
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		log.Fatalf("pgx.ParseConfig: %v", err)
	}

	// Set the DialFunc to use the Cloud SQL Go Connector dialer.
	// This is what allows the application to connect to Cloud SQL securely.
	config.DialFunc = func(ctx context.Context, network, instance string) (net.Conn, error) {
		return d.Dial(ctx, instanceConnectionName, opts...)
	}

	// Create a new database connection pool.
	db, err := sql.Open("pgx", stdlib.RegisterConnConfig(config))
	if err != nil {
		log.Fatalf("sql.Open: %v", err)
	}
	// Close the database connection when the application exits.
	defer db.Close()

	// Create an observable gauge metric to record the number of open connections.
	_, err = meter.Int64ObservableGauge(
		"go_open_connections",
		metric.WithDescription("The number of open connections to the database"),
		// The callback function will be called periodically to record the metric value.
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			// Get the database connection stats.
			stats := db.Stats()
			// Record the number of open connections.
			o.Observe(int64(stats.OpenConnections), metric.WithAttributes(
				// Add a label to the metric to identify the database name.
				attribute.String("db.name", dbName),
			))
			return nil
		}),
	)
	if err != nil {
		log.Fatalf("failed to create observable gauge: %v", err)
	}

	// Ping the database to verify the connection.
	log.Println("Pinging database...")
	err = db.PingContext(context.Background())
	if err != nil {
		log.Fatalf("failed to ping database: %v", err)
	}

	log.Println("Successfully connected to the database!")
	log.Println("Application is now running and exporting metrics...")

	// Keep the application running indefinitely so that metrics can be exported.
	select {}
}
