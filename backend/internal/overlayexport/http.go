package overlayexport

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"time"
)

type Handler struct {
	service   *service
	tokenFile string
}

func NewHandler(socket, snapshotterRoot, usersRoot, stateDir, node, jobNamespace, tokenFile string, concurrency int, maxBytes, maxFileBytes, bytesPerSecond int64) (http.Handler, error) {
	info, err := os.Stat(tokenFile)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0377 != 0 {
		return nil, fmt.Errorf("internal token file must be readable only by its owner")
	}
	s, err := newService(layerResolver{socket: socket, snapshotterRoot: snapshotterRoot, jobNamespacePrefix: jobNamespace}, usersRoot, stateDir, node, concurrency, maxBytes, maxFileBytes, bytesPerSecond)
	if err != nil {
		return nil, err
	}
	h := &Handler{service: s, tokenFile: tokenFile}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /internal/v1/selfcheck", h.auth(h.selfcheck))
	mux.HandleFunc("POST /internal/v1/overlay/inspect", h.auth(h.inspect))
	mux.HandleFunc("POST /internal/v1/overlay/export", h.auth(h.export))
	mux.HandleFunc("GET /internal/v1/overlay/tasks/{taskId}", h.auth(h.task))
	return mux, nil
}

func (h *Handler) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data, err := os.ReadFile(h.tokenFile)
		if err != nil {
			writeError(w, failure{503, "internal authentication unavailable"})
			return
		}
		provided := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		providedDigest := sha256.Sum256([]byte(provided))
		valid := 0
		for _, line := range strings.Split(string(data), "\n") {
			token := strings.TrimSpace(line)
			if token == "" {
				continue
			}
			tokenDigest := sha256.Sum256([]byte(token))
			valid |= subtle.ConstantTimeCompare(providedDigest[:], tokenDigest[:])
		}
		if valid != 1 {
			writeError(w, failure{401, "unauthorized"})
			return
		}
		next(w, r)
	}
}

func decode(w http.ResponseWriter, r *http.Request, d any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(d); err != nil {
		writeError(w, failure{400, "invalid request"})
		return false
	}
	return true
}

func (h *Handler) inspect(w http.ResponseWriter, r *http.Request) {
	var req InspectRequest
	if !decode(w, r, &req) {
		return
	}
	result, err := h.service.inspect(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
func (h *Handler) export(w http.ResponseWriter, r *http.Request) {
	var req ExportRequest
	if !decode(w, r, &req) {
		return
	}
	result, err := h.service.export(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, 202, result)
}
func (h *Handler) task(w http.ResponseWriter, r *http.Request) {
	uid, _ := strconv.ParseUint(r.URL.Query().Get("userID"), 10, 64)
	result, err := h.service.getTask(r.PathValue("taskId"), uint(uid), r.URL.Query().Get("jobName"), r.URL.Query().Get("node"))
	if err != nil {
		writeError(w, err)
		return
	}
	status := http.StatusOK
	if result.Status == "failed" && (result.ErrorCode == http.StatusGone || result.ErrorCode == http.StatusInsufficientStorage || result.ErrorCode == http.StatusServiceUnavailable) {
		status = result.ErrorCode
	}
	writeJSON(w, status, result)
}

func (h *Handler) selfcheck(w http.ResponseWriter, r *http.Request) {
	checks := map[string]string{}
	for name, p := range map[string]string{"containerdSocket": h.service.resolver.socket, "snapshotterRoot": h.service.resolver.snapshotterRoot, "usersRoot": h.service.usersRoot, "stateDir": h.service.stateDir} {
		if _, err := os.Stat(p); err != nil {
			checks[name] = "unavailable"
		} else {
			checks[name] = "ok"
		}
	}
	if err := overlayFeaturesAllowed(); err != nil {
		checks["overlayFeatures"] = "unsupported"
	} else {
		checks["overlayFeatures"] = "ok"
	}
	if conn, err := net.DialTimeout("unix", h.service.resolver.socket, 2*time.Second); err != nil {
		checks["containerdConnect"] = "unavailable"
	} else {
		_ = conn.Close()
		checks["containerdConnect"] = "ok"
	}
	if raw := r.URL.Query().Get("userSpace"); raw != "" {
		space, err := cleanRelative(raw)
		if err != nil || space == "." {
			checks["cephfsWrite"] = "invalid user space"
		} else {
			uid, _ := strconv.Atoi(r.URL.Query().Get("nbUID"))
			gid, _ := strconv.Atoi(r.URL.Query().Get("nbGID"))
			if err := h.service.selfcheckWrite(space, uid, gid); err != nil {
				checks["cephfsWrite"] = "failed"
			} else {
				checks["cephfsWrite"] = "ok"
			}
		}
	}
	if containerID := r.URL.Query().Get("containerID"); containerID != "" {
		req := InspectRequest{PodUID: r.URL.Query().Get("podUID"), PodNamespace: r.URL.Query().Get("podNamespace"), ContainerName: r.URL.Query().Get("containerName"), ContainerID: containerID}
		layer, err := h.service.resolver.resolve(r.Context(), req)
		if err != nil {
			checks["containerIdentity"] = "failed"
		} else {
			checks["containerIdentity"] = "ok"
			if err := selfcheckSource(layer.upperdir, r.URL.Query().Get("sourcePath")); err != nil {
				checks["sourceRead"] = "failed"
			} else {
				checks["sourceRead"] = "ok"
			}
		}
	}
	status := 200
	for _, value := range checks {
		if value != "ok" {
			status = 503
			break
		}
	}
	writeJSON(w, status, map[string]any{"checks": checks})
}

func selfcheckSource(upperdir, sourcePath string) error {
	root, err := os.OpenRoot(upperdir)
	if err != nil {
		return err
	}
	defer root.Close()
	if sourcePath == "" {
		f, err := root.Open(".")
		if err != nil {
			return err
		}
		return f.Close()
	}
	clean, err := cleanRelative(sourcePath)
	if err != nil || clean == "." {
		return fmt.Errorf("invalid selfcheck source path")
	}
	parent, err := openSafeDir(root, path.Dir(clean))
	if err != nil {
		return err
	}
	defer parent.Close()
	info, err := parent.Lstat(path.Base(clean))
	if err != nil || !info.Mode().IsRegular() {
		return fmt.Errorf("source file unavailable")
	}
	f, err := parent.Open(path.Base(clean))
	if err != nil {
		return err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return fmt.Errorf("selfcheck source changed")
	}
	var one [1]byte
	_, err = f.Read(one[:])
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func writeError(w http.ResponseWriter, err error) {
	var f failure
	if !errors.As(err, &f) {
		f = failure{500, "internal export failure"}
	}
	writeJSON(w, f.status, map[string]string{"error": f.message})
}

func ValidateConfig(socket, root, users, state, node, token string) error {
	for name, p := range map[string]string{"socket": socket, "snapshotter": root, "users": users, "state": state, "node": node, "token": token} {
		if strings.TrimSpace(p) == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	return nil
}
