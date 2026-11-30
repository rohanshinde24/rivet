package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	pb "github.com/rohanshinde24/rivet/api/rivet/v1"
	"github.com/rohanshinde24/rivet/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	addresses := flag.String("nodes", "127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103", "comma-separated voter addresses")
	idText := flag.String("client-id", "", "16-byte client ID in hex; retain for a retry")
	sequence := flag.Uint64("sequence", 1, "write sequence, retained across retries")
	timeout := flag.Duration("timeout", 5*time.Second, "total request deadline")
	flag.Parse()
	args := flag.Args()
	if len(args) < 1 {
		return fmt.Errorf("usage: rivet-client [flags] get KEY | put KEY VALUE | delete KEY | status")
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	nodes := strings.Split(*addresses, ",")
	if args[0] == "status" {
		successes := 0
		for _, addr := range nodes {
			conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			attempt, finish := context.WithTimeout(ctx, 500*time.Millisecond)
			s, err := pb.NewKVClient(conn).Status(attempt, &pb.StatusRequest{})
			finish()
			conn.Close()
			if err != nil {
				fmt.Fprintf(os.Stderr, "%s: %v\n", addr, err)
				continue
			}
			b, _ := json.Marshal(s)
			fmt.Println(string(b))
			successes++
		}
		if successes == 0 {
			return fmt.Errorf("no replicas reachable")
		}
		return nil
	}
	c, err := client.New(nodes)
	if err != nil {
		return err
	}
	defer c.Close()
	var response any
	if args[0] == "get" {
		if len(args) != 2 {
			return fmt.Errorf("get requires KEY")
		}
		response, err = c.Get(ctx, []byte(args[1]))
	} else {
		if (args[0] == "put" && len(args) != 3) || (args[0] == "delete" && len(args) != 2) || (args[0] != "put" && args[0] != "delete") {
			return fmt.Errorf("expected put KEY VALUE or delete KEY")
		}
		id := make([]byte, 16)
		if *idText == "" {
			if _, err = rand.Read(id); err != nil {
				return err
			}
		} else {
			id, err = hex.DecodeString(*idText)
			if err != nil || len(id) != 16 {
				return fmt.Errorf("client-id must be 32 hex digits")
			}
		}
		// Emit before sending so an ambiguous outcome can be retried identically.
		fmt.Fprintf(os.Stderr, "client-id=%s sequence=%d\n", hex.EncodeToString(id), *sequence)
		identity := &pb.RequestIdentity{ClientId: id, Sequence: *sequence}
		if args[0] == "put" {
			response, err = c.Put(ctx, []byte(args[1]), []byte(args[2]), identity)
		} else {
			response, err = c.Delete(ctx, []byte(args[1]), identity)
		}
	}
	if err != nil {
		return err
	}
	b, err := json.Marshal(response)
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}
