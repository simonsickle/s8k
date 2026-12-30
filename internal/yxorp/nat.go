package yxorp

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// nat is the last resort: a couple of iptables rules for service ports that
// cannot be bound because the host got there first.
type nat struct {
	ready bool
	rules map[addr][]string
}

const chain = "S8K-SERVICES"

func iptables(args ...string) error {
	out, err := exec.Command("iptables", append([]string{"-w", "-t", "nat"}, args...)...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("iptables %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (n *nat) init() error {
	if n.ready {
		return nil
	}
	if iptables("-N", chain) != nil { // it exists, from a previous life
		if err := iptables("-F", chain); err != nil {
			return err
		}
	}
	for _, from := range []string{"PREROUTING", "OUTPUT"} {
		if iptables("-C", from, "-j", chain) != nil {
			if err := iptables("-I", from, "-j", chain); err != nil {
				return err
			}
		}
	}
	n.ready, n.rules = true, map[addr][]string{}
	return nil
}

func (n *nat) redirect(a addr, port int) error {
	if err := n.init(); err != nil {
		return err
	}
	proto := "tcp"
	if a.proto == corev1.ProtocolUDP {
		proto = "udp"
	}
	to := addr{a.proto, a.ip, port}
	rule := []string{"-d", a.ip.String(), "-p", proto, "--dport", strconv.Itoa(a.port), "-j", "DNAT", "--to-destination", to.String()}
	if err := iptables(append([]string{"-A", chain}, rule...)...); err != nil {
		return err
	}
	n.rules[a] = rule
	log.Printf("%s is taken on the host; redirecting it to %s", a, to)
	return nil
}

func (n *nat) remove(a addr) {
	if rule, ok := n.rules[a]; ok {
		if err := iptables(append([]string{"-D", chain}, rule...)...); err != nil {
			log.Printf("%v", err)
		}
		delete(n.rules, a)
	}
}

func (n *nat) clear() {
	if !n.ready {
		return
	}
	for _, from := range []string{"PREROUTING", "OUTPUT"} {
		iptables("-D", from, "-j", chain)
	}
	iptables("-F", chain)
	iptables("-X", chain)
}
