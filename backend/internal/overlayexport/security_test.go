package overlayexport

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestScanRejectsSymlinkAndUnscannedSelection(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "home", "user"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "home", "user", "ok.txt"), []byte("ok"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "home", "user", "escape")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	preview, match, err := scanLayer(context.Background(), root, []string{"home/user/ok.txt"})
	if err != nil {
		t.Fatal(err)
	}
	if len(match) != 1 || len(preview.Files) != 1 {
		t.Fatalf("unexpected scan: %+v", preview)
	}
	_, _, err = scanLayer(context.Background(), root, []string{"home/user/escape/private"})
	if !errors.Is(err, errInvalidSelection) {
		t.Fatalf("expected invalid selection, got %v", err)
	}
}

func TestDestinationRootRejectsIntermediateSymlink(t *testing.T) {
	outside := t.TempDir()
	dest := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dest, "recovery")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dest)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := mkdirs(root, "recovery/sub", os.Getuid(), os.Getgid()); err == nil {
		t.Fatal("symlink parent accepted")
	}
	if _, err := os.Stat(filepath.Join(outside, "sub")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("outside modified: %v", err)
	}
}

func TestUserSpaceRootRejectsSiblingSymlink(t *testing.T) {
	users := t.TempDir()
	if err := os.Mkdir(filepath.Join(users, "other"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("other", filepath.Join(users, "mine")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(users)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if space, err := openUserSpace(root, "mine"); err == nil {
		_ = space.Close()
		t.Fatal("symlinked user root accepted")
	}
}

func TestCopy0600AndNoOverwrite(t *testing.T) {
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "private"), []byte("content"), 0600); err != nil {
		t.Fatal(err)
	}
	src, err := os.OpenRoot(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := os.OpenRoot(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	info, err := src.Lstat("private")
	if err != nil {
		t.Fatal(err)
	}
	entry := FileEntry{Path: "private", Size: info.Size()}
	if err := copyOne(src, dst, "private", entry, os.Getuid(), os.Getgid(), 100<<20, func(int64) {}); err != nil {
		t.Fatal(err)
	}
	if err := copyOne(src, dst, "private", entry, os.Getuid(), os.Getgid(), 100<<20, func(int64) {}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("overwrite unexpectedly allowed: %v", err)
	}
}

func TestCopyRejectsSymlinkSwapAfterPreview(t *testing.T) {
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(srcDir, "work"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "work", "data"), []byte("safe"), 0600); err != nil {
		t.Fatal(err)
	}
	src, err := os.OpenRoot(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dst, err := os.OpenRoot(dstDir)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	_, selected, err := scanLayer(context.Background(), src, []string{"work/data"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(srcDir, "work", "data")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(t.TempDir(), "private"), filepath.Join(srcDir, "work", "data")); err != nil {
		t.Fatal(err)
	}
	if err := dst.Mkdir("work", 0700); err != nil {
		t.Fatal(err)
	}
	if err := copyOne(src, dst, "work/data", selected["work/data"], os.Getuid(), os.Getgid(), 1<<20, func(int64) {}); err == nil {
		t.Fatal("source replacement was copied")
	}
}

func TestValidateUpperdir(t *testing.T) {
	root := "/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs"
	if err := validateUpperdir(root, root+"/snapshots/123/fs"); err != nil {
		t.Fatal(err)
	}
	if err := validateUpperdir(root, root+"/../other/snapshots/123/fs"); err == nil {
		t.Fatal("escaped path accepted")
	}
}

func TestTaskIDBindsOwnerJobAndNode(t *testing.T) {
	users := t.TempDir()
	state := t.TempDir()
	s, err := newService(layerResolver{}, users, state, "node-1", 2, 1<<30, 1<<28, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	id, err := s.signTask(ExportRequest{UserID: 42, JobName: "job-1", Node: "node-1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(id) > 80 {
		t.Fatalf("task ID is too long for state filename: %d", len(id))
	}
	if !s.verifyTask(id, 42, "job-1", "node-1") {
		t.Fatal("valid task ID rejected")
	}
	for _, tc := range []struct {
		uid       uint
		job, node string
	}{{43, "job-1", "node-1"}, {42, "job-2", "node-1"}, {42, "job-1", "node-2"}} {
		if s.verifyTask(id, tc.uid, tc.job, tc.node) {
			t.Fatal("task ID accepted for wrong identity")
		}
	}
	task := Task{TaskID: id, Status: "running", TargetPath: "space/recovery/test"}
	if err := s.persist(task); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(users, "space", "recovery", partialName("test", id)), 0700); err != nil {
		t.Fatal(err)
	}
	s2, err := newService(layerResolver{}, users, state, "node-1", 2, 1<<30, 1<<28, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := s2.getTask(id, 42, "job-1", "node-1")
	if err != nil {
		t.Fatal(err)
	}
	if recovered.Status != "failed" || recovered.ErrorCode != 503 {
		t.Fatalf("bad recovery: %+v", recovered)
	}
	if _, err := os.Stat(filepath.Join(users, "space", "recovery", partialName("test", id))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial not removed: %v", err)
	}
}

func TestAtomicExportDoesNotReplaceExistingTarget(t *testing.T) {
	source := t.TempDir()
	users := t.TempDir()
	state := t.TempDir()
	if err := os.MkdirAll(filepath.Join(source, "home", "alice"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "home", "alice", "note.txt"), []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(users, "mine"), 0700); err != nil {
		t.Fatal(err)
	}
	s, err := newService(layerResolver{}, users, state, "node", 2, 1<<30, 1<<28, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	entry := FileEntry{Path: "home/alice/note.txt", Size: 8}
	req := ExportRequest{UserSpace: "mine", TargetSubPath: "recovery/job", NBUID: os.Getuid(), NBGID: os.Getgid(), IncludeEnvTxt: true}
	layer := layerInfo{upperdir: source, image: "image", digest: "sha256:test"}
	if err := s.copyExport(req, layer, map[string]FileEntry{entry.Path: entry}, nil, "task-one"); err != nil {
		t.Fatal(err)
	}
	landing := filepath.Join(users, "mine", "recovery", "job", "home", "alice", "note.txt")
	data, err := os.ReadFile(landing)
	if err != nil || string(data) != "original" {
		t.Fatalf("bad landing: %q, %v", data, err)
	}
	if err := s.copyExport(req, layer, map[string]FileEntry{entry.Path: entry}, nil, "task-two"); err == nil {
		t.Fatal("existing target was replaced")
	}
	data, err = os.ReadFile(landing)
	if err != nil || string(data) != "original" {
		t.Fatalf("existing target changed: %q, %v", data, err)
	}
}
