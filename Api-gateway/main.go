package main

import (
	"context"
	"fmt"
	"log"
	"time"
	"net/http"
	userpb "github.com/Adityarai122/user-proto"       // user proto import
	paymentpb "github.com/Adityarai122/payment-proto" // payment proto import
	"github.com/gin-gonic/gin"

	grpcclient "github.com/Adityarai112/Api-gateway/reconnect" // reconnect logic for gRPC
)

// gRPC clients (shared across all requests)
var UserClient userpb.UserServiceClient
var PaymentClient paymentpb.PaymentServiceClient

// Worker pool settings
const workerCount = 5 // number of workers in the pool

// Job struct represents a single request that will be processed by worker
type Job struct {
	JobType string        // type of job: add_user / make_payment
	Payload interface{}   // actual payload of request
	Ctx     context.Context // context for timeout / cancellation
	Result  chan interface{} // channel to send result back to handler
}

// JobQueue stores incoming requests; acts as queue for workers
var JobQueue = make(chan Job, 100) // max 100 requests in queue

func main() {
	// Create gRPC connection to User service with retry logic
	userConn := grpcclient.DialWithRetry("localhost:9000", 5, 2*time.Second)
	UserClient = userpb.NewUserServiceClient(userConn) // create gRPC client

	// Create gRPC connection to Payment service with retry logic
	paymentConn := grpcclient.DialWithRetry("localhost:9001", 5, 2*time.Second)
	PaymentClient = paymentpb.NewPaymentServiceClient(paymentConn) // create gRPC client

	// Start fixed number of workers
	for i := 0; i < workerCount; i++ {
		go worker(i, JobQueue) // each worker runs in its own goroutine
	}

	r := gin.Default()

	// Rate limiting middleware: max 10 requests per second
	r.Use(RateLimiter(10, time.Second))

	// Define HTTP endpoints
	r.GET("/user/create", UserCreation) // create user
	r.GET("/user", UserHandler)         // simple user handler
	r.GET("/payment", PaymentHandler)   // simple payment handler

	log.Println("API Gateway running on port 8080")
	r.Run(":8080") // start Gin server
}

// Worker function: processes jobs from JobQueue
func worker(id int, jobs <-chan Job) {
	for job := range jobs { // continuously listen for incoming jobs
		switch job.JobType {
		case "add_user":
			user := job.Payload.(*userpb.User)          // cast payload to User
			ctx, cancel := context.WithTimeout(job.Ctx, 3*time.Second) // 3s timeout for gRPC
			defer cancel()
			res, err := UserClient.AddUser(ctx, user) // call gRPC
			if err != nil {
				job.Result <- fmt.Errorf("worker %d: %v", id, err) // send error back
			} else {
				job.Result <- res // send success response back
			}
		case "make_payment":
			payment := job.Payload.(*paymentpb.HelloRequest) // cast payload to Payment
			ctx, cancel := context.WithTimeout(job.Ctx, 3*time.Second)
			defer cancel()
			res, err := PaymentClient.ServerReply(ctx, payment)
			if err != nil {
				job.Result <- fmt.Errorf("worker %d: %v", id, err)
			} else {
				job.Result <- res
			}
		}
	}
}

// Simple Rate Limiter Middleware for Gin
func RateLimiter(max int, per time.Duration) gin.HandlerFunc {
	ticker := time.NewTicker(per / time.Duration(max)) // generate tokens at fixed rate
	return func(c *gin.Context) {
		<-ticker.C           // wait for token
		c.Next()             // process request
	}
}

// UserCreation handler using worker pool
func UserCreation(c *gin.Context) {
	job := Job{
		JobType: "add_user",                     // type of job
		Payload: &userpb.User{Id: 32, Name: "aditya"}, // payload
		Ctx:     c.Request.Context(),            // context for request
		Result:  make(chan interface{}),         // channel to receive result
	}
	JobQueue <- job // enqueue job to worker pool

	select {
	case res := <-job.Result: // wait for worker to process
		c.JSON(http.StatusOK, gin.H{"result": res})
	case <-time.After(5 * time.Second): // overall request timeout
		c.JSON(http.StatusGatewayTimeout, gin.H{"error": "request timed out"})
	}
}

// UserHandler demo using worker pool
func UserHandler(c *gin.Context) {
	job := Job{
		JobType: "add_user", // demo job type
		Payload: &userpb.User{Id: 1, Name: "test"},
		Ctx:     c.Request.Context(),
		Result:  make(chan interface{}),
	}
	JobQueue <- job // enqueue
	select {
	case res := <-job.Result:
		c.JSON(http.StatusOK, gin.H{"result": res})
	case <-time.After(5 * time.Second):
		c.JSON(http.StatusGatewayTimeout, gin.H{"error": "request timed out"})
	}
}

// PaymentHandler using worker pool
func PaymentHandler(c *gin.Context) {
	job := Job{
		JobType: "make_payment",
		Payload: &paymentpb.HelloRequest{Name: "aditya"},
		Ctx:     c.Request.Context(),
		Result:  make(chan interface{}),
	}
	JobQueue <- job // enqueue
	select {
	case res := <-job.Result:
		c.JSON(http.StatusOK, gin.H{"result": res})
	case <-time.After(5 * time.Second):
		c.JSON(http.StatusGatewayTimeout, gin.H{"error": "request timed out"})
	}
}
