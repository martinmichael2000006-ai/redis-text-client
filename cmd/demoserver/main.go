// Command demoserver runs the demo Redis-like server on its own.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"strconv"

	"redistextclient/demoserver"
)

func main() {
	host := flag.String("host", "127.0.0.1", "listen host")
	port := flag.Int("port", 6379, "listen port")
	password := flag.String("password", "", "require AUTH")
	user := flag.String("user", "default", "user name accepted by AUTH <user> <password>")
	latency := flag.Duration("latency", 0, "simulated network round trip per request, e.g. 2ms")
	flag.Parse()
	addr := net.JoinHostPort(*host, strconv.Itoa(*port))
	srv, err := demoserver.Start(addr, *user, *password)
	if err != nil {
		log.Fatalf("cannot listen on %s: %v", addr, err)
	}
	srv.SetLatency(*latency)
	fmt.Printf("demo server listening on %s (Ctrl+C to stop)\n", addr)
	select {}
}
