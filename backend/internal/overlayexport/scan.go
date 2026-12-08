package overlayexport

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"time"
)

const maxScanEntries = 200000
const maxPreviewFiles = 1000
const maxPathBytes = 1024

var errInvalidSelection = errors.New("selected path is not a scanned regular file")

// scanLayer only follows paths through os.Root. Lstat is intentional: overlay
// whiteouts, symlinks and special files must never enter the export set.
func scanLayer(ctx context.Context, root *os.Root, selected []string) (InspectResponse, map[string]FileEntry, error) {
	result := InspectResponse{Available: true, Files: make([]FileEntry, 0, 256)}
	wanted := make(map[string]bool, len(selected))
	for _, raw := range selected {
		clean, err := cleanRelative(raw)
		if err != nil || clean == "." {
			return result, nil, errInvalidSelection
		}
		wanted[clean] = false
	}
	matched := make(map[string]FileEntry, len(wanted))
	stack := []string{"."}
	entries := 0
	hardStop := false
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			result.Truncated = true
			break
		}
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		dirRoot, err := openSafeDir(root, dir)
		if err != nil {
			return result, nil, err
		}
		f, err := dirRoot.Open(".")
		if err != nil {
			_ = dirRoot.Close()
			return result, nil, err
		}
		for {
			batch, readErr := f.ReadDir(128)
			for _, de := range batch {
				entries++
				if entries > maxScanEntries || ctx.Err() != nil {
					result.Truncated = true
					hardStop = true
					break
				}
				name := path.Join(dir, de.Name())
				if len(name) > maxPathBytes {
					result.Truncated = true
					continue
				}
				if dropped(name) {
					continue
				}
				info, statErr := dirRoot.Lstat(de.Name())
				if statErr != nil {
					continue
				} // GC may race the scan; export revalidates.
				if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() && !info.IsDir() {
					continue
				}
				if info.IsDir() {
					stack = append(stack, name)
					continue
				}
				category := "user"
				if systemChanged(name) {
					category = "system"
					result.SystemChangedCount++
				}
				entry := FileEntry{Path: name, Size: info.Size(), Category: category, ModifiedAt: info.ModTime(), fileInfo: info}
				if len(result.pipPackages) < 500 && strings.HasSuffix(name, ".dist-info/METADATA") {
					if pkg := readPipMetadata(dirRoot, de.Name(), info); pkg != "" {
						result.pipPackages = append(result.pipPackages, pkg)
					}
				}
				result.TotalBytes += info.Size()
				if len(result.Files) < maxPreviewFiles {
					result.Files = append(result.Files, entry)
				} else {
					result.Truncated = true
				}
				if _, ok := wanted[name]; ok {
					wanted[name] = true
					matched[name] = entry
				}
			}
			if hardStop || readErr == io.EOF {
				break
			}
			if readErr != nil {
				_ = f.Close()
				_ = dirRoot.Close()
				return result, nil, readErr
			}
		}
		_ = f.Close()
		_ = dirRoot.Close()
		if hardStop || ctx.Err() != nil {
			break
		}
	}
	for _, found := range wanted {
		if !found {
			return result, nil, errInvalidSelection
		}
	}
	sort.Slice(result.Files, func(i, j int) bool { return result.Files[i].Path < result.Files[j].Path })
	sort.Strings(result.pipPackages)
	return result, matched, nil
}

// openSafeDir anchors each component to the already-open source root. It
// rejects symlinks and detects a directory swapped between Lstat and OpenRoot.
func openSafeDir(root *os.Root, dir string) (*os.Root, error) {
	current, err := root.OpenRoot(".")
	if err != nil {
		return nil, err
	}
	if dir == "." {
		return current, nil
	}
	for _, part := range strings.Split(dir, "/") {
		before, err := current.Lstat(part)
		if err != nil {
			_ = current.Close()
			return nil, err
		}
		if !before.IsDir() || before.Mode()&os.ModeSymlink != 0 {
			_ = current.Close()
			return nil, fmt.Errorf("unsafe source directory")
		}
		next, err := current.OpenRoot(part)
		if err != nil {
			_ = current.Close()
			return nil, err
		}
		f, err := next.Open(".")
		if err != nil {
			_ = next.Close()
			_ = current.Close()
			return nil, err
		}
		after, err := f.Stat()
		_ = f.Close()
		if err != nil || !os.SameFile(before, after) {
			_ = next.Close()
			_ = current.Close()
			return nil, fmt.Errorf("source directory changed")
		}
		_ = current.Close()
		current = next
	}
	return current, nil
}

func readPipMetadata(root *os.Root, name string, before os.FileInfo) string {
	f, err := root.Open(name)
	if err != nil {
		return ""
	}
	defer f.Close()
	after, err := f.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) {
		return ""
	}
	reader := bufio.NewScanner(io.LimitReader(f, 64<<10))
	var pkg, version string
	for reader.Scan() {
		line := reader.Text()
		if strings.HasPrefix(line, "Name: ") {
			pkg = strings.TrimSpace(strings.TrimPrefix(line, "Name: "))
		}
		if strings.HasPrefix(line, "Version: ") {
			version = strings.TrimSpace(strings.TrimPrefix(line, "Version: "))
		}
		if pkg != "" && version != "" {
			break
		}
	}
	if pkg == "" || version == "" || strings.ContainsAny(pkg+version, "\r\n\x00") {
		return ""
	}
	return pkg + "==" + version
}

func cleanRelative(raw string) (string, error) {
	if raw == "" || strings.HasPrefix(raw, "/") || strings.Contains(raw, "\\") || strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("invalid relative path")
	}
	if len(raw) > maxPathBytes {
		return "", fmt.Errorf("path is too long")
	}
	for _, part := range strings.Split(raw, "/") {
		if part == ".." || part == "" {
			return "", fmt.Errorf("invalid path component")
		}
	}
	clean := path.Clean(raw)
	if clean == ".." || strings.HasPrefix(clean, "../") {
		return "", fmt.Errorf("path escapes root")
	}
	return clean, nil
}

func dropped(name string) bool {
	if strings.HasPrefix(path.Base(name), ".wh.") {
		return true
	}
	p := "/" + strings.TrimPrefix(name, "./") + "/"
	for _, prefix := range []string{"/run/secrets/", "/dev/", "/proc/", "/sys/", "/tmp/"} {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	for _, exact := range []string{"/etc/resolv.conf/", "/etc/hosts/", "/etc/hostname/"} {
		if p == exact {
			return true
		}
	}
	return strings.Contains(p, "/__pycache__/")
}

func systemChanged(name string) bool {
	p := "/" + strings.TrimPrefix(name, "./") + "/"
	for _, part := range []string{"/site-packages/", "/dist-packages/", "/conda/pkgs/", "/.cache/", "/.local/lib/"} {
		if strings.Contains(p, part) {
			return true
		}
	}
	for _, prefix := range []string{"/usr/", "/var/lib/apt/", "/var/lib/dpkg/", "/var/cache/"} {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

func scanWithTimeout(parent context.Context, root *os.Root, selected []string) (InspectResponse, map[string]FileEntry, error) {
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	return scanLayer(ctx, root, selected)
}
