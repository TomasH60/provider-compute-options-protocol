package leasefi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	mtypes "pkg.akt.dev/go/node/market/v1"
)

var ErrUnbound = errors.New("lease is not bound to this provider on LeaseFi")

type Window struct {
	Start time.Time
	End   time.Time
}

func Enabled() bool { return os.Getenv("LEASEFI_OPTIONS_RPC_URL") != "" }

func Lookup(ctx context.Context, mode, owner string, dseq uint64, gseq uint32, provider string, hash []byte) (Window, error) {
	path := os.Getenv("AKASH_BID_PRICE_SCRIPT_PATH")
	if path == "" {
		return Window{}, errors.New("LeaseFi requires AKASH_BID_PRICE_SCRIPT_PATH")
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path) // nolint: gosec // Operator-configured executable.
	cmd.Env = append(os.Environ(),
		"LEASEFI_SLOT_MODE="+mode,
		"AKASH_OWNER="+owner,
		fmt.Sprintf("AKASH_DSEQ=%d", dseq),
		fmt.Sprintf("AKASH_GSEQ=%d", gseq),
		"AKASH_PROVIDER="+provider,
		"AKASH_MANIFEST_HASH="+hex.EncodeToString(hash),
	)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		var exit *exec.ExitError
		if mode == "recover" && errors.As(err, &exit) && exit.ExitCode() == 3 {
			return Window{}, ErrUnbound
		}
		return Window{}, fmt.Errorf("LeaseFi window lookup: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	fields := strings.Fields(string(output))
	if len(fields) != 2 {
		return Window{}, errors.New("invalid LeaseFi window")
	}
	start, startErr := strconv.ParseInt(fields[0], 10, 64)
	end, endErr := strconv.ParseInt(fields[1], 10, 64)
	if startErr != nil || endErr != nil || start <= 0 || end <= start {
		return Window{}, errors.New("invalid LeaseFi window")
	}
	return Window{Start: time.Unix(start, 0), End: time.Unix(end, 0)}, nil
}

func deadlinePath(id mtypes.LeaseID) (string, error) {
	home := os.Getenv("AKASH_HOME")
	if home == "" {
		return "", errors.New("LeaseFi requires a persistent AKASH_HOME")
	}
	key := sha256.Sum256([]byte(os.Getenv("AKASH_CHAIN_ID") + "\n" + strings.ToLower(os.Getenv("LEASEFI_OPTIONS_REGISTRY")) + "\n" + id.String()))
	return filepath.Join(home, "leasefi-deadlines", fmt.Sprintf("%x", key)), nil
}

// RememberEnd persists admission before Kubernetes can start the workload.
func RememberEnd(id mtypes.LeaseID, end time.Time) error {
	path, err := deadlinePath(id)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".deadline-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := fmt.Fprintln(file, end.Unix())
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func ReadEnd(id mtypes.LeaseID) (time.Time, error) {
	path, err := deadlinePath(id)
	if err != nil {
		return time.Time{}, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return time.Time{}, err
	}
	unix, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || unix <= 0 {
		return time.Time{}, errors.New("invalid saved LeaseFi deadline")
	}
	return time.Unix(unix, 0), nil
}
