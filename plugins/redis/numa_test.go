package redis

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blueprint-uservices/blueprint/blueprint/pkg/coreplugins/address"
	"github.com/blueprint-uservices/blueprint/blueprint/pkg/ir"
	"github.com/blueprint-uservices/blueprint/plugins/docker"
)

type captureWorkspace struct {
	docker.ContainerWorkspace
	declared bool
	env      map[string]string
	command  []string
}

func (w *captureWorkspace) DeclarePrebuiltInstance(string, string, ...ir.IRNode) error {
	w.declared = true
	return nil
}
func (w *captureWorkspace) SetEnvironmentVariable(_ string, key, value string) error {
	w.env[key] = value
	return nil
}
func (w *captureWorkspace) SetContainerCommand(_ string, args []string) error {
	w.command = args
	return nil
}

func TestNUMAGeneration(t *testing.T) {
	for _, tc := range []struct {
		input, mode string
		invalid     bool
	}{{"", "auto", false}, {"auto", "auto", false}, {"01", "1", false},
		{"off", "off", false}, {"-1", "", true}, {"0,1", "", true}, {"bogus", "", true}} {
		t.Run(tc.input, func(t *testing.T) {
			t.Setenv(RedisNUMANodeEnv, tc.input)
			w := &captureWorkspace{env: map[string]string{}}
			node := &RedisContainer{InstanceName: "cache", BindAddr: &address.BindConfig{}}
			err := node.AddContainerInstance(w)
			if tc.invalid {
				if err == nil || w.declared {
					t.Fatal("invalid policy must fail before declaring the container")
				}
				return
			}
			if err != nil || !w.declared {
				t.Fatalf("declare: %v", err)
			}
			if tc.mode == "off" {
				if w.command != nil || len(w.env) != 0 {
					t.Fatal("off must preserve the image's default command and environment")
				}
				return
			}
			if w.env[RedisNUMANodeEnv] != tc.mode || len(w.command) != 3 {
				t.Fatalf("wrong startup policy: %+v", w)
			}
			if strings.Contains(w.command[2], "$") {
				t.Fatal("launcher must survive Compose/Kompose dollar interpolation")
			}
		})
	}
}

func TestNUMASelectionRespectsContainerCPUAndMemorySets(t *testing.T) {
	for _, tc := range []struct {
		name, mode, allowed, mems, want string
		fail                            bool
	}{
		{"auto", "auto", "1-2,4,12", "0-1", "node=0 cpus=1,2", false},
		{"cpu_subset", "auto", "4,12", "0-1", "node=1 cpus=4,12", false},
		{"memory_subset", "auto", "1,4", "1", "node=1 cpus=4", false},
		{"explicit", "1", "1-2,4,12", "0-1", "node=1 cpus=4,12", false},
		{"unavailable_node", "0", "4,12", "0-1", "No usable NUMA node", true},
		{"unavailable_memory", "0", "1,4", "1", "No usable NUMA node", true},
		{"bad_runtime_policy", "bad", "0-15", "0-1", "Invalid BLUEPRINT", true},
		{"runtime_opt_out", "off", "0-15", "0-1", "redis-server", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name, value string, mode os.FileMode) {
				t.Helper()
				path := filepath.Join(dir, name)
				if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(value), mode); err != nil {
					t.Fatal(err)
				}
			}
			write("status", "Cpus_allowed_list:\t"+tc.allowed+"\nMems_allowed_list:\t"+tc.mems+"\n", 0644)
			write("nodes/node0/cpulist", "0-3,8-11\n", 0644)
			write("nodes/node1/cpulist", "4-7,12-15\n", 0644)
			for _, name := range []string{"taskset", "docker-entrypoint.sh"} {
				write("bin/"+name, "#!/bin/sh\nprintf '%s\\n' \"$@\"\n", 0755)
			}
			script := strings.ReplaceAll(numaStartScript, "/proc/self/status", filepath.Join(dir, "status"))
			script = strings.ReplaceAll(script, "/sys/devices/system/node", filepath.Join(dir, "nodes"))
			cmd := exec.Command("sh", "-ec", script)
			cmd.Env = append(os.Environ(), "PATH="+filepath.Join(dir, "bin")+":"+os.Getenv("PATH"), RedisNUMANodeEnv+"="+tc.mode)
			out, err := cmd.CombinedOutput()
			if (err != nil) != tc.fail || !strings.Contains(string(out), tc.want) {
				t.Fatalf("err=%v, output=%s; wanted %q (failure=%v)", err, out, tc.want, tc.fail)
			}
		})
	}
}
