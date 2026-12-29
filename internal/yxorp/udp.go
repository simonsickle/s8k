package yxorp

import (
	"context"
	"math/rand/v2"
	"net"
	"net/netip"
	"sync"
	"time"

	"golang.org/x/net/ipv4"
)

const udpIdle = time.Minute

// shuffled is the load balancing algorithm. It is tested regularly with lists
// of length one.
func shuffled(s []string) []string {
	rand.Shuffle(len(s), func(i, j int) { s[i], s[j] = s[j], s[i] })
	return s
}

// serveUDP keeps one upstream socket per client, because UDP has no
// connections and everybody pretends that it does.
func (p *Proxy) serveUDP(ctx context.Context, a addr, t target) (func(), int, error) {
	raw, err := reusePort.ListenPacket(ctx, "udp4", a.String())
	if err != nil {
		return nil, 0, err
	}
	pc := ipv4.NewPacketConn(raw)
	// Replies must come from the address the client spoke to, even if this
	// socket listens on all of them.
	pc.SetControlMessage(ipv4.FlagDst, true)

	var mu sync.Mutex
	flows := map[netip.AddrPort]net.Conn{}
	go func() {
		buf := make([]byte, 65535)
		for {
			n, cm, from, err := pc.ReadFrom(buf)
			if err != nil {
				select {
				case <-ctx.Done():
					return
				default:
				}
				if ne, ok := err.(net.Error); !ok || !ne.Temporary() {
					break
				}
				continue
			}
			client := from.(*net.UDPAddr).AddrPort()
			mu.Lock()
			up := flows[client]
			mu.Unlock()
			if up == nil {
				bs := shuffled(p.backends(t))
				if len(bs) == 0 {
					continue
				}
				if up, err = net.Dial("udp", bs[0]); err != nil {
					continue
				}
				mu.Lock()
				flows[client] = up
				mu.Unlock()
				var src net.IP
				if cm != nil {
					src = cm.Dst
				}
				go func() {
					defer func() {
						mu.Lock()
						delete(flows, client)
						mu.Unlock()
						up.Close()
					}()
					buf := make([]byte, 65535)
					for {
						up.SetReadDeadline(time.Now().Add(udpIdle))
						n, err := up.Read(buf)
						if err != nil {
							return
						}
						if _, err := pc.WriteTo(buf[:n], &ipv4.ControlMessage{Src: src}, from); err != nil {
							return
						}
					}
				}()
			}
			up.Write(buf[:n])
		}
		mu.Lock()
		defer mu.Unlock()
		for _, up := range flows {
			up.Close()
		}
	}()
	return func() { raw.Close() }, raw.LocalAddr().(*net.UDPAddr).Port, nil
}
