// Guest stand-in for a session daemon.
//
// It does what a real in-guest daemon would have to do around a snapshot:
// finish its "prepare" work, report ready, then wait. When a session identity
// appears in the metadata service (MMDS) it dials OUT to the control listener
// and registers under that identity. The identity is never in the snapshot.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	mrand "math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"
)

const (
	mmds     = "http://169.254.169.254"
	listener = "172.16.0.1:9000"
)

// Keep-alive is off on purpose: a pooled connection made before the snapshot
// is dead after a restore, and the first request on it would hang to timeout.
var client = &http.Client{
	Timeout:   500 * time.Millisecond,
	Transport: &http.Transport{DisableKeepAlives: true},
}

var (
	token      string
	nonce      string     // made at process start; proves memory survived a restore
	cachedRand string     // random bytes read once, before any snapshot
	prng       *mrand.Rand // userspace generator seeded before any snapshot
)

// mmdsGet reads one path of the metadata store. A missing path is "not there yet".
func mmdsGet(path string) (any, bool) {
	for attempt := 0; attempt < 2; attempt++ {
		if token == "" {
			req, _ := http.NewRequest("PUT", mmds+"/latest/api/token", nil)
			req.Header.Set("X-metadata-token-ttl-seconds", "21600")
			resp, err := client.Do(req)
			if err != nil {
				return nil, false
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 200 {
				return nil, false
			}
			token = string(b)
		}
		req, _ := http.NewRequest("GET", mmds+path, nil)
		req.Header.Set("X-metadata-token", token)
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, false
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == 401 { // a restored VM has a new MMDS: the old token is void
			token = ""
			continue
		}
		if resp.StatusCode != 200 {
			return nil, false
		}
		var v any
		json.Unmarshal(b, &v)
		return v, true
	}
	return nil, false
}

func send(ev map[string]any) {
	b, _ := json.Marshal(ev)
	for i := 0; i < 500; i++ {
		c, err := net.DialTimeout("tcp", listener, 300*time.Millisecond)
		if err == nil {
			c.Write(append(b, '\n'))
			c.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func read(p string) string {
	b, _ := os.ReadFile(p)
	return strings.TrimSpace(string(b))
}

func rnd(n int) string {
	b := make([]byte, n)
	rand.Read(b) // getrandom(2): the kernel generator, not cached in userspace
	return hex.EncodeToString(b)
}

func facts(event string) map[string]any {
	return map[string]any{
		"event":       event,
		"nonce":       nonce,
		"boot_id":     read("/proc/sys/kernel/random/boot_id"),
		"machine_id":  read("/etc/machine-id"),
		"hostname":    read("/proc/sys/kernel/hostname"),
		"cached_rand": cachedRand,
		"prng_next":   prng.Int63(),
		"kernel_rand": rnd(16),
		"fresh_uuid":  read("/proc/sys/kernel/random/uuid"),
		"wall_ns":     time.Now().UnixNano(),
		"uptime":      read("/proc/uptime"),
		"prepared":    read("/root/prepared.txt"),
		"kernel":      read("/proc/sys/kernel/osrelease"),
	}
}

func main() {
	nonce = rnd(8)
	cachedRand = rnd(16)
	prng = mrand.New(mrand.NewSource(time.Now().UnixNano()))

	var md map[string]any
	for {
		exec.Command("ip", "route", "replace", "169.254.169.254", "dev", "eth0").Run()
		if v, ok := mmdsGet("/"); ok {
			md, _ = v.(map[string]any)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Stand-in for prepare: use a build credential, then scrub what can be scrubbed.
	if s, ok := md["build_secret"].(string); ok {
		os.WriteFile("/root/.build_secret", []byte(s), 0o600)
		exec.Command("sync").Run() // make sure it really reached the disk before the delete
		os.ReadFile("/root/.build_secret")
		os.Remove("/root/.build_secret")
	}
	md = nil
	os.WriteFile("/root/prepared.txt", []byte("prepared-"+nonce), 0o644)
	exec.Command("sync").Run()
	send(facts("ready"))

	// Poll only the session path, so the build credential is read exactly once.
	last := ""
	for {
		if v, ok := mmdsGet("/session"); ok {
			if s, ok := v.(map[string]any); ok {
				name, _ := s["name"].(string)
				if name != "" && name != last {
					exec.Command("ip", "neigh", "flush", "dev", "eth0").Run()
					f := facts("registered")
					f["session"] = name
					f["token"] = s["token"]
					send(f)
					last = name
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
}
