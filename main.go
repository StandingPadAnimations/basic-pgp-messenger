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
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

func main() {
	name := flag.String("name", "", "display peer")
	listenAddr := flag.String("listen", ":9001", "address to listen on")
	peerAddr := flag.String("peer", "", "address to connect to")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt,
		syscall.SIGTERM)
	defer stop()

	p := newPeer(*name)
	if err := p.listen(*listenAddr); err != nil {
		log.Fatalf("Error listening on %s: %v\n", *listenAddr, err)
	}
	if *peerAddr != "" {
		go p.dial(ctx, *peerAddr)
	}

	stdin := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !stdin.Scan() {
			break
		}

		text := strings.TrimSpace(stdin.Text())
		if text == "" {
			continue
		}
		if text == "/quit" {
			break
		}

		msg := fmt.Sprintf("[%s]: %s", *name, text)
		p.broadcast(msg)
		fmt.Println(msg)
	}
}
