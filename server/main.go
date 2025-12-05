package main

import (
	"errors"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sync"
	"time"
)

type Message struct {
	FromID   string
	Text     string
	TimeUnix int64
}

type RegisterArgs struct {
	ClientID   string
	ClientAddr string // host:port where the client's RPC server listens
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

// ClientEntry stores info about a connected client
type ClientEntry struct {
	ID   string
	Addr string
	Conn *rpc.Client
}

type ChatServer struct {
	mu      sync.Mutex
	clients map[string]*ClientEntry
	history []Message
}

func NewChatServer() *ChatServer {
	return &ChatServer{
		clients: make(map[string]*ClientEntry),
	}
}

func (s *ChatServer) Register(args RegisterArgs, reply *RegisterReply) error {
	if args.ClientID == "" || args.ClientAddr == "" {
		return errors.New("missing client id or address")
	}

	// connect back to client
	clientConn, err := rpc.Dial("tcp", args.ClientAddr)
	if err != nil {
		return fmt.Errorf("failed to dial client %s at %s: %w", args.ClientID, args.ClientAddr, err)
	}

	s.mu.Lock()
	// add or replace
	s.clients[args.ClientID] = &ClientEntry{
		ID:   args.ClientID,
		Addr: args.ClientAddr,
		Conn: clientConn,
	}
	// copy history to reply
	reply.History = append([]Message(nil), s.history...)
	s.mu.Unlock()

	// broadcast join message to all other clients (concurrently)
	joinMsg := Message{
		FromID:   "SYSTEM",
		Text:     fmt.Sprintf("User %s joined", args.ClientID),
		TimeUnix: time.Now().Unix(),
	}
	s.appendAndBroadcast(joinMsg, args.ClientID)
	return nil
}

func (s *ChatServer) Send(args SendArgs, reply *SendReply) error {
	if args.FromID == "" || args.Text == "" {
		return errors.New("missing from or text")
	}
	msg := Message{
		FromID:   args.FromID,
		Text:     args.Text,
		TimeUnix: time.Now().Unix(),
	}

	s.appendAndBroadcast(msg, args.FromID)

	s.mu.Lock()
	reply.History = append([]Message(nil), s.history...)
	s.mu.Unlock()
	return nil
}

func (s *ChatServer) appendAndBroadcast(msg Message, excludeID string) {
	// append to history under lock
	s.mu.Lock()
	s.history = append(s.history, msg)

	// copy clients list to avoid holding lock during network calls
	clients := make([]*ClientEntry, 0, len(s.clients))
	for id, c := range s.clients {
		// skip excluded client (no self-echo)
		if id == excludeID {
			continue
		}
		clients = append(clients, c)
	}
	s.mu.Unlock()

	// broadcast concurrently
	var wg sync.WaitGroup
	errCh := make(chan error, len(clients))
	for _, c := range clients {
		wg.Add(1)
		go func(ent *ClientEntry) {
			defer wg.Done()
			var ok bool
			callErr := ent.Conn.Call("ClientRPC.Push", msg, &ok)
			if callErr != nil {
				errCh <- fmt.Errorf("error calling client %s: %w", ent.ID, callErr)
			}
		}(c)
	}
	wg.Wait()
	close(errCh)
	// optionally log errors
	for e := range errCh {
		log.Println("broadcast error:", e)
	}
}

func main() {
	server := NewChatServer()
	rpc.RegisterName("ChatServer", server)

	listener, err := net.Listen("tcp", ":1234")
	if err != nil {
		log.Fatalf("listen error: %v", err)
	}
	log.Println("ChatServer listening on :1234")
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Println("accept error:", err)
			continue
		}
		go rpc.ServeConn(conn)
	}
}
