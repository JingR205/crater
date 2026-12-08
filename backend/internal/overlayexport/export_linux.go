package overlayexport

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type failure struct {
	status  int
	message string
}

func (f failure) Error() string { return f.message }

type service struct {
	resolver                               layerResolver
	usersRoot, stateDir                    string
	maxBytes, maxFileBytes, bytesPerSecond int64
	node                                   string
	key                                    []byte
	slots                                  chan struct{}
	mu                                     sync.Mutex
	tasks                                  map[string]*Task
	busy                                   map[string]bool
}

func newService(resolver layerResolver, usersRoot, stateDir, node string, concurrency int, maxBytes, maxFileBytes, bytesPerSecond int64) (*service, error) {
	if concurrency < 1 || maxBytes < 1 || maxFileBytes < 1 || bytesPerSecond < 1 {
		return nil, fmt.Errorf("invalid limits")
	}
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		return nil, err
	}
	if err := os.Chmod(stateDir, 0700); err != nil {
		return nil, err
	}
	key, err := loadKey(path.Join(stateDir, "signing.key"))
	if err != nil {
		return nil, err
	}
	s := &service{resolver: resolver, usersRoot: usersRoot, stateDir: stateDir, node: node, key: key, slots: make(chan struct{}, concurrency), maxBytes: maxBytes, maxFileBytes: maxFileBytes, bytesPerSecond: bytesPerSecond, tasks: map[string]*Task{}, busy: map[string]bool{}}
	s.recoverTasks()
	return s, nil
}

func loadKey(file string) ([]byte, error) {
	if data, err := os.ReadFile(file); err == nil {
		if len(data) != 32 {
			return nil, fmt.Errorf("invalid signing key")
		}
		return data, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		return os.ReadFile(file)
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err = f.Write(key); err != nil {
		return nil, err
	}
	return key, f.Sync()
}

func (s *service) acquire() bool {
	select {
	case s.slots <- struct{}{}:
		return true
	default:
		return false
	}
}
func (s *service) release() { <-s.slots }

func (s *service) inspect(ctx context.Context, req InspectRequest) (InspectResponse, error) {
	if !s.acquire() {
		return InspectResponse{}, failure{429, "node is busy"}
	}
	defer s.release()
	if err := overlayFeaturesAllowed(); err != nil {
		return InspectResponse{}, failure{409, "unsupported overlay feature"}
	}
	layer, err := s.resolver.resolve(ctx, req)
	if err != nil {
		return InspectResponse{}, err
	}
	root, err := os.OpenRoot(layer.upperdir)
	if err != nil {
		return InspectResponse{}, failure{410, "gc_reclaimed"}
	}
	defer root.Close()
	result, _, err := scanWithTimeout(ctx, root, nil)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return result, failure{410, "gc_reclaimed"}
		}
		return result, err
	}
	result.EnvironmentTxt = environmentText(layer, result.pipPackages)
	return result, nil
}

func environmentText(layer layerInfo, packages []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Base image: %s\nImage digest: %s\n\nUpper-layer pip packages (partial):\n", layer.image, layer.digest)
	for _, pkg := range packages {
		fmt.Fprintf(&b, "- %s\n", pkg)
	}
	return b.String()
}

func (s *service) export(ctx context.Context, req ExportRequest) (Task, error) {
	if req.UserID == 0 || req.JobName == "" || req.Node != s.node || req.UserSpace == "" || req.NBUID < 0 || req.NBGID < 0 || len(req.SelectedPaths) == 0 && !req.IncludeEnvTxt {
		return Task{}, failure{400, "invalid export request"}
	}
	if !s.acquire() {
		return Task{}, failure{429, "node is busy"}
	}
	s.mu.Lock()
	if s.busy[req.ContainerID] {
		s.mu.Unlock()
		s.release()
		return Task{}, failure{409, "container export already running"}
	}
	s.busy[req.ContainerID] = true
	s.mu.Unlock()
	release := func() { s.mu.Lock(); delete(s.busy, req.ContainerID); s.mu.Unlock(); s.release() }
	if err := overlayFeaturesAllowed(); err != nil {
		release()
		return Task{}, failure{409, "unsupported overlay feature"}
	}
	layer, err := s.resolver.resolve(ctx, req.InspectRequest)
	if err != nil {
		release()
		return Task{}, err
	}
	source, err := os.OpenRoot(layer.upperdir)
	if err != nil {
		release()
		return Task{}, failure{410, "gc_reclaimed"}
	}
	defer source.Close()
	preview, matched, err := scanWithTimeout(ctx, source, req.SelectedPaths)
	if err != nil {
		release()
		if errors.Is(err, os.ErrNotExist) {
			return Task{}, failure{410, "gc_reclaimed"}
		}
		return Task{}, failure{400, "invalid selected paths"}
	}
	var total int64
	for _, f := range matched {
		if f.Size < 0 || f.Size > s.maxFileBytes || total > s.maxBytes-f.Size {
			release()
			return Task{}, failure{413, "export exceeds size limit"}
		}
		total += f.Size
	}
	if req.IncludeEnvTxt {
		total += int64(len(environmentText(layer, preview.pipPackages)))
		if len(preview.pipPackages) > 0 {
			total += int64(len(strings.Join(preview.pipPackages, "\n")) + 1)
		}
		if total > s.maxBytes {
			release()
			return Task{}, failure{413, "export exceeds size limit"}
		}
	}
	if req.QuotaRemainingBytes > 0 && total > req.QuotaRemainingBytes {
		release()
		return Task{}, failure{507, "user storage quota is insufficient"}
	}
	if req.TargetSubPath == "" {
		req.TargetSubPath = path.Join("recovery", req.JobName+"-"+time.Now().UTC().Format("20060102-150405"))
	}
	target, err := cleanRelative(strings.TrimPrefix(req.TargetSubPath, "/"))
	if err != nil || target == "." {
		release()
		return Task{}, failure{400, "invalid target path"}
	}
	if len(path.Base(target)) > 120 {
		release()
		return Task{}, failure{400, "target name too long"}
	}
	space, err := cleanRelative(req.UserSpace)
	if err != nil || space == "." {
		release()
		return Task{}, failure{400, "invalid user space"}
	}
	req.TargetSubPath = target
	req.UserSpace = space
	users, err := os.OpenRoot(s.usersRoot)
	if err != nil {
		release()
		return Task{}, failure{503, "user storage unavailable"}
	}
	userRoot, err := openUserSpace(users, space)
	_ = users.Close()
	if err != nil {
		release()
		return Task{}, failure{503, "user space unavailable"}
	}
	if _, err := userRoot.Lstat(target); err == nil {
		_ = userRoot.Close()
		release()
		return Task{}, failure{409, "target already exists"}
	} else if !errors.Is(err, os.ErrNotExist) {
		_ = userRoot.Close()
		release()
		return Task{}, failure{400, "invalid target path"}
	}
	statFile, err := userRoot.Open(".")
	if err != nil {
		_ = userRoot.Close()
		release()
		return Task{}, failure{503, "user storage unavailable"}
	}
	var stat unix.Statfs_t
	statErr := unix.Fstatfs(int(statFile.Fd()), &stat)
	quotaRemaining, quotaErr := cephQuotaRemaining(int(statFile.Fd()))
	_ = statFile.Close()
	_ = userRoot.Close()
	if statErr == nil && uint64(total) > stat.Bavail*uint64(stat.Bsize) {
		release()
		return Task{}, failure{507, "user storage has insufficient free space"}
	}
	if quotaErr == nil && quotaRemaining >= 0 && total > quotaRemaining {
		release()
		return Task{}, failure{507, "user storage quota is insufficient"}
	}
	taskID, err := s.signTask(req)
	if err != nil {
		release()
		return Task{}, err
	}
	task := Task{TaskID: taskID, Status: "running", TotalBytes: total, TargetPath: path.Join(space, target), UserID: req.UserID, JobName: req.JobName, Node: req.Node, ContainerID: req.ContainerID}
	s.mu.Lock()
	s.tasks[taskID] = &task
	s.mu.Unlock()
	if err := s.persist(task); err != nil {
		s.mu.Lock()
		delete(s.tasks, taskID)
		s.mu.Unlock()
		release()
		return Task{}, failure{503, "task state unavailable"}
	}
	go func() { defer release(); s.runExport(req, layer, matched, preview.pipPackages, taskID) }()
	return task, nil
}

func (s *service) signTask(req ExportRequest) (string, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return "", err
	}
	payload := taskPayload(req.UserID, req.JobName, req.Node, nonce)
	mac := hmac.New(sha256.New, s.key)
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(nonce) + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil)), nil
}

func taskPayload(userID uint, jobName, node string, nonce []byte) []byte {
	payload := strconv.FormatUint(uint64(userID), 10) + "\x00" + jobName + "\x00" + node + "\x00"
	return append([]byte(payload), nonce...)
}

func (s *service) verifyTask(id string, userID uint, jobName, node string) bool {
	parts := strings.Split(id, ".")
	if len(parts) != 2 {
		return false
	}
	nonce, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil || len(nonce) != 16 {
		return false
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, s.key)
	_, _ = mac.Write(taskPayload(userID, jobName, node, nonce))
	return hmac.Equal(sig, mac.Sum(nil))
}

func (s *service) getTask(id string, userID uint, jobName, node string) (Task, error) {
	if !s.verifyTask(id, userID, jobName, node) {
		return Task{}, failure{403, "task does not belong to caller"}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if t := s.tasks[id]; t != nil {
		return *t, nil
	}
	data, err := os.ReadFile(path.Join(s.stateDir, id+".json"))
	if err != nil {
		return Task{}, failure{410, "task state unavailable"}
	}
	var task Task
	if json.Unmarshal(data, &task) != nil {
		return Task{}, failure{503, "task state invalid"}
	}
	return task, nil
}

func (s *service) persist(t Task) error {
	data, err := json.Marshal(t)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(s.stateDir, ".task-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := f.Chmod(0600); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path.Join(s.stateDir, t.TaskID+".json")); err != nil {
		return err
	}
	dir, err := os.Open(s.stateDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (s *service) update(id string, fn func(*Task)) {
	s.mu.Lock()
	t := s.tasks[id]
	if t != nil {
		fn(t)
		if err := s.persist(*t); err != nil {
			log.Printf("snapshotd task state persist failed: %v", err)
		}
	}
	s.mu.Unlock()
}

func (s *service) addProgress(id string, n int64) {
	s.mu.Lock()
	if t := s.tasks[id]; t != nil {
		t.CopiedBytes += n
	}
	s.mu.Unlock()
}

func (s *service) runExport(req ExportRequest, layer layerInfo, matched map[string]FileEntry, packages []string, id string) {
	err := s.copyExport(req, layer, matched, packages, id)
	s.update(id, func(t *Task) {
		if err == nil {
			t.Status = "succeeded"
		} else {
			t.Status = "failed"
			if errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.ENOSPC) {
				t.ErrorCode = 507
				t.Error = "507: user storage is full"
			} else if errors.Is(err, os.ErrNotExist) {
				t.ErrorCode = 410
				t.Error = "410: source layer was reclaimed"
			} else {
				t.Error = "export failed; check node logs"
			}
		}
	})
}

func (s *service) copyExport(req ExportRequest, layer layerInfo, matched map[string]FileEntry, packages []string, id string) error {
	src, err := os.OpenRoot(layer.upperdir)
	if err != nil {
		return err
	}
	defer src.Close()
	users, err := os.OpenRoot(s.usersRoot)
	if err != nil {
		return err
	}
	defer users.Close()
	space, err := openUserSpace(users, req.UserSpace)
	if err != nil {
		return err
	}
	defer space.Close()
	target := strings.TrimPrefix(req.TargetSubPath, "/")
	if target == "" {
		target = path.Join("recovery", req.JobName+"-"+time.Now().UTC().Format("20060102-150405"))
	}
	parentName := path.Dir(target)
	finalName := path.Base(target)
	if err := mkdirs(space, parentName, req.NBUID, req.NBGID); err != nil {
		return err
	}
	parent, err := space.OpenRoot(parentName)
	if err != nil {
		return err
	}
	defer parent.Close()
	partial := partialName(finalName, id)
	if err := parent.Mkdir(partial, 0700); err != nil {
		return err
	}
	defer parent.RemoveAll(partial)
	stage, err := parent.OpenRoot(partial)
	if err != nil {
		return err
	}
	defer stage.Close()
	for name, entry := range matched {
		if err := mkdirs(stage, path.Dir(name), req.NBUID, req.NBGID); err != nil {
			return err
		}
		if err := copyOne(src, stage, name, entry, req.NBUID, req.NBGID, s.bytesPerSecond, func(n int64) { s.addProgress(id, n) }); err != nil {
			return err
		}
	}
	if req.IncludeEnvTxt {
		f, err := stage.OpenFile("environment.txt", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		written, writeErr := io.WriteString(f, environmentText(layer, packages))
		err = writeErr
		if err == nil {
			s.addProgress(id, int64(written))
		}
		if err == nil {
			err = finishFile(f, 0644, time.Now(), req.NBUID, req.NBGID)
		}
		_ = f.Close()
		if err != nil {
			return err
		}
		if len(packages) > 0 {
			f, err := stage.OpenFile("requirements.txt", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			written, writeErr := io.WriteString(f, strings.Join(packages, "\n")+"\n")
			err = writeErr
			if err == nil {
				s.addProgress(id, int64(written))
			}
			if err == nil {
				err = finishFile(f, 0644, time.Now(), req.NBUID, req.NBGID)
			}
			_ = f.Close()
			if err != nil {
				return err
			}
		}
	}
	if err := chmodChownDir(stage, req.NBUID, req.NBGID); err != nil {
		return err
	}
	pf, err := parent.Open(".")
	if err != nil {
		return err
	}
	defer pf.Close()
	if err := unix.Renameat2(int(pf.Fd()), partial, int(pf.Fd()), finalName, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	return nil
}

func partialName(finalName, id string) string {
	sum := sha256.Sum256([]byte(id))
	return fmt.Sprintf(".%s-%x.partial", finalName, sum[:8])
}

func (s *service) recoverTasks() {
	entries, err := os.ReadDir(s.stateDir)
	if err != nil {
		log.Printf("snapshotd state read failed: %v", err)
		return
	}
	users, err := os.OpenRoot(s.usersRoot)
	if err != nil {
		log.Printf("snapshotd users root unavailable during recovery: %v", err)
		return
	}
	defer users.Close()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(path.Join(s.stateDir, entry.Name()))
		if err != nil {
			continue
		}
		var task Task
		if json.Unmarshal(data, &task) != nil || task.Status != "running" || task.TaskID+".json" != entry.Name() {
			continue
		}
		if clean, err := cleanRelative(task.TargetPath); err == nil && clean == task.TargetPath {
			parent, err := users.OpenRoot(path.Dir(clean))
			if err == nil {
				_ = parent.RemoveAll(partialName(path.Base(clean), task.TaskID))
				_ = parent.Close()
			}
		}
		task.Status = "failed"
		task.Error = "export interrupted by daemon restart"
		task.ErrorCode = 503
		if err := s.persist(task); err != nil {
			log.Printf("snapshotd recovery state persist failed: %v", err)
		}
	}
}

func mkdirs(root *os.Root, dir string, uid, gid int) error {
	if dir == "." {
		return nil
	}
	parts := strings.Split(dir, "/")
	current := ""
	for _, part := range parts {
		current = path.Join(current, part)
		created := false
		if err := root.Mkdir(current, 0777); err == nil {
			created = true
		} else if !errors.Is(err, os.ErrExist) {
			return err
		}
		sub, err := root.OpenRoot(current)
		if err != nil {
			return err
		}
		if created {
			if err := chmodChownDir(sub, uid, gid); err != nil {
				_ = sub.Close()
				return err
			}
		}
		_ = sub.Close()
	}
	return nil
}

func openUserSpace(users *os.Root, name string) (*os.Root, error) {
	parts := strings.Split(name, "/")
	current := ""
	var before os.FileInfo
	for _, part := range parts {
		current = path.Join(current, part)
		info, err := users.Lstat(current)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("user space contains a symlink or non-directory")
		}
		before = info
	}
	root, err := users.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	f, err := root.Open(".")
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	after, err := f.Stat()
	_ = f.Close()
	if err != nil || !os.SameFile(before, after) {
		_ = root.Close()
		return nil, fmt.Errorf("user space changed while opening")
	}
	return root, nil
}

func chmodChownDir(root *os.Root, uid, gid int) error {
	f, err := root.Open(".")
	if err != nil {
		return err
	}
	defer f.Close()
	if err := unix.Fchmod(int(f.Fd()), 0777); err != nil {
		return err
	}
	return unix.Fchown(int(f.Fd()), uid, gid)
}

func copyOne(src, dst *os.Root, name string, entry FileEntry, uid, gid int, rate int64, progress func(int64)) error {
	parent, err := openSafeDir(src, path.Dir(name))
	if err != nil {
		return err
	}
	defer parent.Close()
	base := path.Base(name)
	before, err := parent.Lstat(base)
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() || entry.fileInfo != nil && !os.SameFile(entry.fileInfo, before) {
		return fmt.Errorf("source changed")
	}
	in, err := parent.Open(base)
	if err != nil {
		return err
	}
	defer in.Close()
	after, err := in.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) {
		return fmt.Errorf("source changed")
	}
	out, err := dst.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer out.Close()
	buf := make([]byte, 128*1024)
	var copied int64
	start := time.Now()
	for {
		n, readErr := in.Read(buf)
		if n > 0 {
			written, writeErr := out.Write(buf[:n])
			copied += int64(written)
			progress(int64(written))
			if writeErr != nil {
				return writeErr
			}
			if written != n {
				return io.ErrShortWrite
			}
			desired := time.Duration(copied * int64(time.Second) / rate)
			if delay := desired - time.Since(start); delay > 0 {
				time.Sleep(delay)
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	if copied != entry.Size {
		return fmt.Errorf("source size changed")
	}
	return finishFile(out, before.Mode().Perm()&^07000, before.ModTime(), uid, gid)
}

func finishFile(f *os.File, mode os.FileMode, mtime time.Time, uid, gid int) error {
	fd := int(f.Fd())
	if err := unix.Fchmod(fd, uint32(mode)); err != nil {
		return err
	}
	tv := unix.NsecToTimeval(mtime.UnixNano())
	if err := unix.Futimes(fd, []unix.Timeval{tv, tv}); err != nil {
		return err
	}
	return unix.Fchown(fd, uid, gid)
}

func storageFailure(err error) error {
	if errors.Is(err, syscall.EDQUOT) || errors.Is(err, syscall.ENOSPC) {
		return failure{507, "user storage is full"}
	}
	return err
}

// CephFS exposes quota and recursive usage as virtual directory xattrs. A
// missing xattr means no quota is configured; write-time EDQUOT remains final.
func cephQuotaRemaining(fd int) (int64, error) {
	read := func(name string) (int64, error) {
		buf := make([]byte, 64)
		n, err := unix.Fgetxattr(fd, name, buf)
		if err != nil {
			return 0, err
		}
		return strconv.ParseInt(strings.TrimSpace(string(buf[:n])), 10, 64)
	}
	max, err := read("ceph.quota.max_bytes")
	if err != nil || max <= 0 {
		return -1, err
	}
	used, err := read("ceph.dir.rbytes")
	if err != nil {
		return -1, err
	}
	return max - used, nil
}

func (s *service) selfcheckWrite(userSpace string, uid, gid int) error {
	users, err := os.OpenRoot(s.usersRoot)
	if err != nil {
		return err
	}
	defer users.Close()
	space, err := openUserSpace(users, userSpace)
	if err != nil {
		return err
	}
	defer space.Close()
	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	stageName := fmt.Sprintf(".snapshotd-selfcheck-%x.partial", nonce)
	finalName := fmt.Sprintf(".snapshotd-selfcheck-%x", nonce)
	if err := space.Mkdir(stageName, 0700); err != nil {
		return err
	}
	defer space.RemoveAll(stageName)
	defer space.RemoveAll(finalName)
	stage, err := space.OpenRoot(stageName)
	if err != nil {
		return err
	}
	defer stage.Close()
	f, err := stage.OpenFile("probe", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write([]byte("snapshotd selfcheck\n"))
	if err == nil {
		err = finishFile(f, 0600, time.Now(), uid, gid)
	}
	_ = f.Close()
	if err != nil {
		return err
	}
	if err := chmodChownDir(stage, uid, gid); err != nil {
		return err
	}
	parent, err := space.Open(".")
	if err != nil {
		return err
	}
	defer parent.Close()
	return unix.Renameat2(int(parent.Fd()), stageName, int(parent.Fd()), finalName, unix.RENAME_NOREPLACE)
}
