// Bench uploads and downloads objects through the gateway and reports latency and
// throughput. Every downloaded object is checked against what was uploaded.
package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

func main() {
	gateway := flag.String("gateway", "http://localhost:8080", "gateway URL")
	token := flag.String("token", "atlas-dev-token", "bearer token")
	count := flag.Int("objects", 100, "number of objects")
	size := flag.Int("size", 8<<20, "object size in bytes")
	workers := flag.Int("concurrency", 16, "parallel clients")
	flag.Parse()

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *workers}}
	call := func(method, path string, body []byte) ([]byte, error) {
		req, err := http.NewRequest(method, *gateway+"/v1/buckets"+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+*token)
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 300 {
			return nil, fmt.Errorf("%s %s: status %d: %s", method, path, resp.StatusCode, data)
		}
		return data, nil
	}

	bucket := fmt.Sprintf("/bench-%d", time.Now().UnixNano())
	if _, err := call("POST", "", []byte(`{"name":"`+bucket[1:]+`"}`)); err != nil {
		log.Fatal(err)
	}
	data := make([]byte, *size)
	rand.Read(data)
	want := sha256.Sum256(data)

	// run calls op once per object and prints what happened.
	run := func(name string, op func(path string) error) {
		var mu sync.Mutex
		var times []time.Duration
		failed := 0
		next := make(chan int)
		var wg sync.WaitGroup
		start := time.Now()
		for range *workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range next {
					began := time.Now()
					err := op(fmt.Sprintf("%s/objects/%d", bucket, i))
					took := time.Since(began)
					mu.Lock()
					if err != nil {
						failed++
						log.Print(err)
					} else {
						times = append(times, took)
					}
					mu.Unlock()
				}
			}()
		}
		for i := range *count {
			next <- i
		}
		close(next)
		wg.Wait()
		elapsed := time.Since(start)

		if len(times) == 0 {
			log.Fatalf("%s: every request failed", name)
		}
		slices.Sort(times)
		percentile := func(p int) time.Duration {
			return times[(len(times)-1)*p/100].Round(100 * time.Microsecond)
		}
		fmt.Printf("%-9s %d ok, %d failed | %6.0f MB/s | %5.0f req/s | p50 %v, p95 %v, p99 %v\n",
			name, len(times), failed, float64(len(times)**size)/1e6/elapsed.Seconds(),
			float64(len(times))/elapsed.Seconds(), percentile(50), percentile(95), percentile(99))
	}

	fmt.Printf("%d objects of %d bytes, %d clients\n", *count, *size, *workers)
	run("upload", func(path string) error {
		_, err := call("PUT", path, data)
		return err
	})
	run("download", func(path string) error {
		got, err := call("GET", path, nil)
		if err == nil && sha256.Sum256(got) != want {
			err = fmt.Errorf("%s: content differs", strings.TrimPrefix(path, "/"))
		}
		return err
	})
}
