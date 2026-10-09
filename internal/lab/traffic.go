package lab

import (
	"net/http"
	"sync"
	"sync/atomic"
)

// Traffic counts what lab clients sent to one lab's listeners, so that a
// run can report exactly how many requests its decisions rest on.
// Requests are lab-listener requests (Client.Send); probes ask the probe
// listener (Client.Probe) and track nothing.
type Traffic struct {
	// Requests is every Send to one of the lab's addresses, whatever its
	// outcome; OK, Denied, and OtherStatus split the answered ones by
	// status (200, 429, anything else), and Errors counts the rest.
	Requests    uint64 `json:"requests"`
	OK          uint64 `json:"ok"`
	Denied      uint64 `json:"denied"`
	OtherStatus uint64 `json:"other_status"`
	Errors      uint64 `json:"errors"`
	// Probes is every Probe to one of the lab's addresses, and
	// ProbeErrors those that got no valid answer.
	Probes      uint64 `json:"probes"`
	ProbeErrors uint64 `json:"probe_errors"`
}

type trafficCounter struct {
	requests, ok, denied, other, errors, probes, probeErrors atomic.Uint64
}

func (c *trafficCounter) snapshot() Traffic {
	return Traffic{
		Requests: c.requests.Load(), OK: c.ok.Load(), Denied: c.denied.Load(), OtherStatus: c.other.Load(),
		Errors: c.errors.Load(), Probes: c.probes.Load(), ProbeErrors: c.probeErrors.Load(),
	}
}

func (c *trafficCounter) request(status int, err error) {
	c.requests.Add(1)
	switch {
	case err != nil:
		c.errors.Add(1)
	case status == http.StatusOK:
		c.ok.Add(1)
	case status == http.StatusTooManyRequests:
		c.denied.Add(1)
	default:
		c.other.Add(1)
	}
}

func (c *trafficCounter) probe(err error) {
	c.probes.Add(1)
	if err != nil {
		c.probeErrors.Add(1)
	}
}

// trafficByAddr maps every listener address of a running lab to its
// counter. Addresses are sockets the lab holds open, so no two running
// labs share one.
var trafficByAddr sync.Map

func countTraffic(addr string) *trafficCounter {
	if v, ok := trafficByAddr.Load(addr); ok {
		c, _ := v.(*trafficCounter)
		return c
	}
	return nil
}

func (l *Lab) registerTraffic() {
	for _, n := range l.Nodes {
		for _, a := range n.Addrs() {
			trafficByAddr.Store(a, &l.traffic)
		}
	}
}

func (l *Lab) unregisterTraffic() {
	for _, n := range l.Nodes {
		for _, a := range n.Addrs() {
			trafficByAddr.CompareAndDelete(a, &l.traffic)
		}
	}
}

// Traffic returns what lab clients have sent to this lab's listeners so
// far, including after Close.
func (l *Lab) Traffic() Traffic { return l.traffic.snapshot() }

// AddTraffic counts requests and probes that a client other than Client
// sent to this lab's listeners (the load generator's keep-alive
// connections), so that the lab's traffic, and the qualification record
// made from it, include them.
func (l *Lab) AddTraffic(t Traffic) {
	c := &l.traffic
	c.requests.Add(t.Requests)
	c.ok.Add(t.OK)
	c.denied.Add(t.Denied)
	c.other.Add(t.OtherStatus)
	c.errors.Add(t.Errors)
	c.probes.Add(t.Probes)
	c.probeErrors.Add(t.ProbeErrors)
}
