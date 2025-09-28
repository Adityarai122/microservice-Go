package main

import (
	"context"
	"fmt"
	"net"

	proto "github.com/Adityarai122/user-proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type server struct {
	proto.UnimplementedUserServiceServer
}

func main() {
	lis, err := net.Listen("tcp", ":9000")
	if err != nil {
		fmt.Println("Failed to listen:", err)
	}
	srv := grpc.NewServer()
	proto.RegisterUserServiceServer(srv, &server{})
	reflection.Register(srv)
	fmt.Println("Server is running on port 9000")
	if err := srv.Serve(lis); err != nil {
		fmt.Println("Failed to serve:", err)
	}
}

func (c *server) ServerReply(ctx context.Context, req *proto.HelloRequest) (*proto.HelloResponse, error) {
	fmt.Printf("ServerReply invoked with request: %+v\n", req)
	return &proto.HelloResponse{
		Message: "i am adiya from server",
	}, nil
}
func (c *server) AddUser(ctx context.Context, user *proto.User)(*proto.Message,error){
	return &proto.Message{
		Msg:"user registered successfully user id is"+string(user.Id),
	},nil
}
