package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"

	"cloud.google.com/go/cloudsqlconn"
	"cloud.google.com/go/cloudsqlconn/sqlserver/mssql"
)

func main() {
	if len(os.Args) != 4 {
		log.Fatalf("Usage: %s <instance-connection-name> <db-user> <db-password>", os.Args[0])
	}
	instanceConnectionName := os.Args[1] // e.g., 'project:region:instance'
	dbUser := os.Args[2]
	dbPassword := os.Args[3]

	// This is the key insight from the test code you provided.
	opts := []cloudsqlconn.Option{
		cloudsqlconn.WithDefaultDialOptions(cloudsqlconn.WithPrivateIP()),
	}

	cleanup, err := mssql.RegisterDriver("cloudsql-mssql", opts...)
	if err != nil {
		log.Fatalf("❌ mssql.RegisterDriver failed: %v", err)
	}
	defer cleanup()

	// THE FIX IS HERE: The database is specified with "?database=master"
	// instead of in the path of the URL.
	dsn := fmt.Sprintf("sqlserver://%s:%s@localhost?database=master&cloudsql=%s",
		dbUser,
		dbPassword,
		instanceConnectionName,
	)

	db, err := sql.Open("cloudsql-mssql", dsn)
	if err != nil {
		log.Fatalf("❌ sql.Open failed: %v", err)
	}
	defer db.Close()

	err = db.PingContext(context.Background())
	if err != nil {
		log.Fatalf("❌ db.Ping failed: %v", err)
	}

	fmt.Println("✅ Success! You have successfully connected to Cloud SQL.")
}
