package client

import (
	"fmt"
	"net/http"
	"os"
	"simple-web-server/src/tracer"

	"github.com/gorilla/websocket"
)

const (
	socketBufferSize  = 1024
	messageBufferSize = 256
)

type Client struct {
	socket *websocket.Conn
	send   chan []byte
	room   *Room
}

var upgrader = &websocket.Upgrader{WriteBufferSize: socketBufferSize, ReadBufferSize: socketBufferSize}

func (c *Client) Read() {
	for {
		if _, msg, err := c.socket.ReadMessage(); err == nil {
			c.room.Forward <- msg
		} else {
			break
		}
	}
	c.socket.Close()
}

func (c *Client) Write() {
	for msg := range c.send {
		if err := c.socket.WriteMessage(websocket.TextMessage, msg); err != nil {
			break
		}
	}
	c.socket.Close()
}

type Room struct {
	Forward chan []byte
	Join    chan *Client
	Leave   chan *Client
	Clients map[*Client]bool
	Tracer  tracer.Tracer
}

func NewRoom() *Room {
	return &Room{
		Forward: make(chan []byte),
		Join:    make(chan *Client),
		Leave:   make(chan *Client),
		Clients: make(map[*Client]bool),
	}
}

func (r *Room) Run() {
	for {
		select {
		case client := <-r.Join:
			r.Clients[client] = true
			r.Tracer.Trace("New client joined")
		case client := <-r.Leave:
			r.Clients[client] = false
			r.Tracer.Trace("Client left")
		case msg := <-r.Forward:
			for client := range r.Clients {
				select {
				case client.send <- msg:
					r.Tracer.Trace(" -- sent to client")
				default:
					delete(r.Clients, client)
					close(client.send)
					r.Tracer.Trace(" -- failed to send, cleaned up client")
				}
			}
		}

	}
}

func (r *Room) ServeHTTP(writer http.ResponseWriter, req *http.Request) {
	socket, err := upgrader.Upgrade(writer, req, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ServeHTTP: %v", err)
		return
	}

	client := Client{
		socket: socket,
		send:   make(chan []byte, messageBufferSize),
		room:   r,
	}

	r.Join <- &client
	defer func() {
		r.Leave <- &client
	}()

	go client.Write()
	client.Read()
}
