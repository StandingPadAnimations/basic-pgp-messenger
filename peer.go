// Copyright (C) 2026 Maryam Sheikh <maryam@standingpad.org>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"
)

type Peer struct {
	name  string
	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func newPeer(name string) *Peer {
	return &Peer{name: name, conns: make(map[net.Conn]struct{})}
}

func (p *Peer) addConn(conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conns[conn] = struct{}{}
}

func (p *Peer) removeConn(conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.conns[conn]; ok {
		delete(p.conns, conn)
		_ = conn.Close()
	}
}

func (p *Peer) broadcast(line string) {
	p.mu.Lock()
	conns := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.mu.Unlock()

	for _, conn := range conns {
		if _, err := io.WriteString(conn, line+"\n"); err != nil {
			log.Printf("Error sending message to %s: %v\n", conn.RemoteAddr(), err)
			p.removeConn(conn)
		}
	}
}

func (p *Peer) listen(addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				log.Println("Error accepting connection:", err)
				continue
			}
			go p.handleConnection(conn)
		}
	}()
	return nil
}

func (p *Peer) dial(ctx context.Context, addr string) {
	delay := 250 * time.Millisecond
	const maxDelay = 5 * time.Second
	for {
		var d net.Dialer
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err == nil {
			go p.handleConnection(conn)
			return
		}
		if ctx.Err != nil {
			return
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, maxDelay)
	}
}

func (p *Peer) handleConnection(conn net.Conn) {
	p.addConn(conn)
	remote := conn.RemoteAddr().String()
	log.Printf("Connected to %s\n", remote)

	defer func() {
		p.removeConn(conn)
		log.Printf("Disconnected from %s\n", remote)
	}()

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		fmt.Printf("\r%s\n> ", scanner.Text())
	}
	if err := scanner.Err(); err != nil {
		log.Printf("Error reading from %s: %v\n", remote, err)
	}
}
