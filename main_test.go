package main

import (
	"context"
	"fmt"
	"os"
	
	"testing"
	"time"

	monitoring "cloud.google.com/go/monitoring/apiv3/v2"
	"cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	"google.golang.org/api/iterator"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestIntegration_MetricExists is an integration test that checks if the
// "open_connections" metric exists in Google Cloud Monitoring.
func TestIntegration_MetricExists(t *testing.T) {
	// This test is an integration test and requires credentials to be configured.
	// It also expects the main application to be running and exporting metrics.
	if os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") == "" && os.Getenv("GCLOUD_PROJECT") == "" {
		t.Skip("Skipping integration test: GOOGLE_APPLICATION_CREDENTIALS or GCLOUD_PROJECT not set.")
	}

	instanceConnectionName := getEnv("INSTANCE_CONNECTION_NAME", "jinphou-playground:us-central1:my-instance")
	projectID, region, instanceName, err := parseInstanceConnectionName(instanceConnectionName)
	if err != nil {
		t.Fatalf("failed to parse INSTANCE_CONNECTION_NAME: %v", err)
	}

	ctx := context.Background()
	c, err := monitoring.NewMetricClient(ctx)
	if err != nil {
		t.Fatalf("Failed to create client: %v", err)
	}
	defer c.Close()

	// It can take a few minutes for the metric to be available in Cloud Monitoring.
	// Poll for up to 3 minutes.
	const (
		pollingInterval = 20 * time.Second
		timeout         = 3 * time.Minute
	)
	var (
		timeSeriesFound bool
		deadline        = time.Now().Add(timeout)
	)

	t.Logf("Start polling for metric 'open_connections' for instance '%s'வுகளை...", instanceName)

	for time.Now().Before(deadline) {
		req := &monitoringpb.ListTimeSeriesRequest{
			Name:   "projects/" + projectID,
			Filter: fmt.Sprintf(`metric.type="workload.googleapis.com/open_connections" AND resource.labels.database_id="%s" AND resource.labels.region="%s"`, instanceName, region),
			Interval: &monitoringpb.TimeInterval{
				EndTime:   timestamppb.Now(),
				StartTime: &timestamppb.Timestamp{Seconds: time.Now().Add(-5 * time.Minute).Unix()},
			},
			View: monitoringpb.ListTimeSeriesRequest_FULL,
		}

		it := c.ListTimeSeries(ctx, req)
		if _, err := it.Next(); err != iterator.Done {
			if err != nil {
				t.Logf("Error fetching time series: %v", err)
				// Don't fail immediately, retry until timeout
			} else {
				t.Log("Metric found!")
				timeSeriesFound = true
				break
			}
		} else {
			t.Log("Metric not yet found, retrying...")
		}

		time.Sleep(pollingInterval)
	}


	if !timeSeriesFound {
		t.Fatal("Test failed: Metric 'open_connections' not found in Cloud Monitoring after 3 minutes.")
	}
}


