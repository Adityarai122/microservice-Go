package reconnect

import (
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// DialWithRetry creates a gRPC connection with retry + backoff logic
func DialWithRetry(address string, maxRetries int, backoff time.Duration) *grpc.ClientConn {
	var conn *grpc.ClientConn
	var err error

	for i := 0; i < maxRetries; i++ {
		conn, err = grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
		if err == nil {
			log.Printf("✅ Connected to gRPC server at %s", address)
			return conn
		}

		log.Printf("⚠️ Failed to connect to %s: %v (retrying in %s)", address, err, backoff)
		time.Sleep(backoff)

		// Exponential backoff
		backoff *= 2
	}

	log.Fatalf("❌ Could not connect to gRPC server at %s after %d retries: %v", address, maxRetries, err)
	return nil
}
