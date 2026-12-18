// Command gui starts the demo server and the GUI, then opens the browser.
package main

import (
	"flag"
	"fmt"
	"log"
	"os/exec"
	"runtime"

	"redistextclient/demoserver"
	"redistextclient/gui"
)

func openBrowser(url string) {
	cmd := exec.Command("xdg-open", url)
	switch runtime.GOOS {
	case "windows":
		cmd = exec.Command("rundll32", "url.dll,FileProtocolHandler", url)
	case "darwin":
		cmd = exec.Command("open", url)
	}
	if cmd.Start() == nil {
		go cmd.Wait()
	}
}

func main() {
	port := flag.Int("gui-port", 8080, "GUI port")
	noDemo := flag.Bool("no-demo-server", false, "use your own Redis server")
	noBrowser := flag.Bool("no-browser", false, "do not open the browser")
	latency := flag.Duration("latency", 0, "demo server: simulated network round trip per request, e.g. 2ms")
	flag.Parse()

	if !*noDemo {
		if srv, err := demoserver.Start("127.0.0.1:6379", "", ""); err != nil {
			fmt.Println("port 6379 is busy; using the server already running there")
		} else {
			srv.SetLatency(*latency)
			fmt.Println("demo server: 127.0.0.1:6379")
		}
	}
	ln, server, err := gui.Listen(*port)
	if err != nil {
		log.Fatalf("cannot start GUI on port %d: %v\nTry: -gui-port 8090", *port, err)
	}
	url := "http://" + ln.Addr().String() + "/"
	fmt.Printf("GUI: %s   (press Ctrl+C to stop)\n", url)
	if !*noBrowser {
		openBrowser(url)
	}
	log.Fatal(server.Serve(ln))
}
