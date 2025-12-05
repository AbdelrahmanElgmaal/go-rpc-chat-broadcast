package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"os"
	"time"
)

type Message struct {
	FromID   string
	Text     string
	TimeUnix int64
}

type RegisterArgs struct {
	ClientID   string
	ClientAddr string
}

type RegisterReply struct {
	History []Message
}

type SendArgs struct {
	FromID string
	Text   string
}

type SendReply struct {
	History []Message
}

// ClientRPC is the RPC service the server will call to push messages
type ClientRPC struct {
	id string
}

func (c *ClientRPC) Push(msg Message, ok *bool) error {
	*ok = true
	// Print received message (no self-echo expected because server won't send to the origin)
	t := time.Unix(msg.TimeUnix, 0).Format(time.RFC3339)
	fmt.Printf("[%s] %s: %s\n", t, msg.FromID, msg.Text)
	return nil
}

func main() {
	var (
		id     = flag.String("id", "", "client id")
		server = flag.String("server", "localhost:1234", "chat server address")
		port   = flag.Int("port", 0, "local port for client RPC (0 for random)")
	)
	flag.Parse()

	if *id == "" {
		fmt.Println("Usage: client -id <your-id> [-server host:port] [-port 0]")
		os.Exit(1)
	}

	// start client RPC listener on chosen port
	addr := fmt.Sprintf(":%d", *port)
	l, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("listen error: %v", err)
	}
	actualAddr := l.Addr().String()
	clientRPC := &ClientRPC{id: *id}
	rpc.RegisterName("ClientRPC", clientRPC)

	// serve RPC in goroutine
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				log.Println("client accept error:", err)
				continue
			}
			go rpc.ServeConn(conn)
		}
	}()

	// connect to server RPC and register
	serverConn, err := rpc.Dial("tcp", *server)
	if err != nil {
		log.Fatalf("failed to dial server: %v", err)
	}
	registerArgs := RegisterArgs{ClientID: *id, ClientAddr: actualAddr}
	var regReply RegisterReply
	if err := serverConn.Call("ChatServer.Register", registerArgs, &regReply); err != nil {
		log.Fatalf("register error: %v", err)
	}

	// print history received on register
	fmt.Println("=== Chat history ===")
	for _, m := range regReply.History {
		fmt.Printf("[%s] %s: %s\n", time.Unix(m.TimeUnix, 0).Format(time.RFC3339), m.FromID, m.Text)
	}
	fmt.Println("====================")

	// read lines from stdin and send to server concurrently
	// use a simple loop; send each line as message
	fmt.Println("Type lines and press enter to send. Ctrl+C to exit.")
	for {
		var input string
		_, err := fmt.Scanln(&input)
		if err != nil {
			// continue on empty lines or read errors
			continue
		}
		sendArgs := SendArgs{FromID: *id, Text: input}
		var sendReply SendReply
		if err := serverConn.Call("ChatServer.Send", sendArgs, &sendReply); err != nil {
			log.Println("send error:", err)
		}
		// Optionally you can print updated history from reply
	}
}
