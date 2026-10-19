// Command healthcheck is a tiny HTTP prober baked into every service image.
//
// It exists because the runtime image is distroless: there is no curl and no
// wget to call from a docker HEALTHCHECK, and shipping a shell into the image
// just for probes would undo the point of distroless.
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080/readyz", "URL to probe")
	timeout := flag.Duration("timeout", 3*time.Second, "request timeout")
	flag.Parse()

	client := &http.Client{Timeout: *timeout}
	resp, err := client.Get(*url)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "healthcheck: %s returned %s\n", *url, resp.Status)
		os.Exit(1)
	}
}
