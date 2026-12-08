package main

import (
	"log"
	"net/http"
	"os"
	"strconv"

	"github.com/raids-lab/crater/internal/overlayexport"
)

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
func number(name string, fallback int64) int64 {
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		log.Fatalf("invalid %s: %v", name, err)
	}
	return n
}

func main() {
	socket := env("CRATER_SNAPSHOTD_CONTAINERD_SOCKET", "/run/containerd/containerd.sock")
	snapshotter := env("CRATER_SNAPSHOTD_SNAPSHOTTER_ROOT", "/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs")
	users := env("CRATER_SNAPSHOTD_USERS_ROOT", "/crater/users")
	state := env("CRATER_SNAPSHOTD_STATE_DIR", "/var/lib/crater/snapshotd")
	node := os.Getenv("CRATER_SNAPSHOTD_NODE_NAME")
	jobNamespace := env("CRATER_SNAPSHOTD_JOB_NAMESPACE", "crater-workspace")
	token := env("CRATER_SNAPSHOTD_TOKEN_FILE", "/etc/crater/snapshotd-auth/internal-token")
	if err := overlayexport.ValidateConfig(socket, snapshotter, users, state, node, token); err != nil {
		log.Fatal(err)
	}
	h, err := overlayexport.NewHandler(socket, snapshotter, users, state, node, jobNamespace, token, int(number("CRATER_SNAPSHOTD_CONCURRENCY", 2)), number("CRATER_SNAPSHOTD_MAX_BYTES", 10<<30), number("CRATER_SNAPSHOTD_MAX_FILE_BYTES", 2<<30), number("CRATER_SNAPSHOTD_BYTES_PER_SECOND", 100<<20))
	if err != nil {
		log.Fatal(err)
	}
	addr := env("CRATER_SNAPSHOTD_LISTEN_ADDR", ":8080")
	log.Printf("snapshotd listening on %s", addr)
	server := http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * 1e9}
	log.Fatal(server.ListenAndServe())
}
