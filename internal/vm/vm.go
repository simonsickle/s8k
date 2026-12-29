// Package vm knows things about the computer. There is only one, so everything
// here is a function of no arguments.
package vm

import (
	"bufio"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

// Name is what the node is called. It is the node. There is not another one.
const Name = "the-node"

// Version is the version s8k reports. Kubernetes 1.38 API, one computer.
var Version = "v1.38.0+s8k.1"

// GitVersion parts for /version.
const (
	Major = "1"
	Minor = "38"
)

// DefaultDataDir is where the cluster lives. Back it up, or do not.
const DefaultDataDir = "/var/lib/s8k"

// DefaultPort is 6443, backwards.
const DefaultPort = 3446

const (
	// AnnotationWanted records the number of replicas somebody hoped for.
	AnnotationWanted = "s8k.dev/replicas-wanted"
	// AnnotationGoroutine marks pods that are not containers at all but
	// goroutines inside s8k. The kubelet leaves them alone.
	AnnotationGoroutine = "s8k.dev/goroutine"
)

// CPUs is the number of logical CPUs.
func CPUs() int { return runtime.NumCPU() }

// Memory returns total and available bytes.
func Memory() (total, available int64) {
	f, err := os.Open("/proc/meminfo")
	if err != nil {
		return 0, 0
	}
	defer f.Close()
	for sc := bufio.NewScanner(f); sc.Scan(); {
		fs := strings.Fields(sc.Text())
		if len(fs) < 2 {
			continue
		}
		n, _ := strconv.ParseInt(fs[1], 10, 64)
		switch fs[0] {
		case "MemTotal:":
			total = n * 1024
		case "MemAvailable:":
			available = n * 1024
		}
	}
	return total, available
}

// Disk returns the size and free bytes of the filesystem holding path.
func Disk(path string) (total, free int64) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0
	}
	return int64(st.Blocks) * int64(st.Bsize), int64(st.Bavail) * int64(st.Bsize)
}

// IP is the address the VM uses to talk to the outside world.
func IP() string {
	// No packet is sent; connecting a UDP socket just picks a route.
	for _, probe := range [][2]string{{"udp4", "192.0.2.1:9"}, {"udp6", "[2001:db8::1]:9"}} {
		c, err := net.Dial(probe[0], probe[1])
		if err != nil {
			continue
		}
		ip := c.LocalAddr().(*net.UDPAddr).IP
		c.Close()
		if !ip.IsLoopback() && !ip.IsUnspecified() {
			return ip.String()
		}
	}
	return "127.0.0.1"
}

func readTrim(path string) string {
	b, _ := os.ReadFile(path)
	return strings.TrimSpace(string(b))
}

// MachineID, BootID and Kernel identify the machine, as if there were others.
func MachineID() string { return readTrim("/etc/machine-id") }
func BootID() string    { return readTrim("/proc/sys/kernel/random/boot_id") }
func Kernel() string    { return readTrim("/proc/sys/kernel/osrelease") }

// OS is the distribution's pretty name.
func OS() string {
	f, err := os.Open("/etc/os-release")
	if err != nil {
		return "Linux"
	}
	defer f.Close()
	for sc := bufio.NewScanner(f); sc.Scan(); {
		if v, ok := strings.CutPrefix(sc.Text(), "PRETTY_NAME="); ok {
			return strings.Trim(v, `"`)
		}
	}
	return "Linux"
}

// CPUTimes returns busy and total jiffies since boot.
func CPUTimes() (busy, total uint64) {
	line, _, _ := strings.Cut(readTrim("/proc/stat"), "\n")
	for i, f := range strings.Fields(line) {
		if i == 0 || i > 8 { // guest time is already counted as user time
			continue
		}
		n, _ := strconv.ParseUint(f, 10, 64)
		total += n
		if i != 4 && i != 5 { // idle, iowait
			busy += n
		}
	}
	return busy, total
}
