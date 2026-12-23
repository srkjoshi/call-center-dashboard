// Package stats computes the /api/stats contract from a run's projection.
package stats

import (
	"math"
	"time"

	"callcenter/internal/domain"
)

// slaWait is the SLA threshold: a wait of at most exactly 20 s is within
// SLA. It is compared with the exact wait, so 20.0004 s is outside even
// though it is 20000 whole milliseconds.
const slaWait = 20 * time.Second

// AgentCounts counts announced agents by current status.
type AgentCounts struct {
	Available int `json:"available"`
	OnCall    int `json:"on_call"`
	Break     int `json:"break"`
	Offline   int `json:"offline"`
}

// Stats is the stats contract body.
type Stats struct {
	TotalCalls     int         `json:"total_calls"`
	Answered       int         `json:"answered"`
	Abandoned      int         `json:"abandoned"`
	InProgress     int         `json:"in_progress"`
	Waiting        int         `json:"waiting"`
	AvgWaitSeconds float64     `json:"avg_wait_seconds"`
	SLAPercent     float64     `json:"sla_percent"`
	Agents         AgentCounts `json:"agents"`
}

// Compute derives the contract stats from one run's calls and agents.
func Compute(calls []domain.Call, agents []domain.Agent) Stats {
	var s Stats
	var waitSum int64
	var timed, withinSLA int
	s.TotalCalls = len(calls)
	for _, c := range calls {
		switch c.Status() {
		case domain.StatusInProgress:
			s.InProgress++
			s.Answered++
		case domain.StatusCompleted:
			s.Answered++
		case domain.StatusAbandoned:
			s.Abandoned++
		case domain.StatusWaiting:
			s.Waiting++
		}
		if w, ok := c.WaitMillis(); ok {
			waitSum += w
			timed++
			if c.AnsweredAt.Sub(*c.QueuedAt) <= slaWait {
				withinSLA++
			}
		}
	}
	if timed > 0 {
		s.AvgWaitSeconds = round1(float64(waitSum) / float64(timed) / 1000)
	}
	if offered := s.Answered + s.Abandoned; offered > 0 {
		s.SLAPercent = round1(100 * float64(withinSLA) / float64(offered))
	}
	for _, a := range agents {
		switch a.Status {
		case "available":
			s.Agents.Available++
		case "on_call":
			s.Agents.OnCall++
		case "break":
			s.Agents.Break++
		case "offline":
			s.Agents.Offline++
		}
	}
	return s
}

// round1 rounds half away from zero to one decimal, like the simulator.
func round1(x float64) float64 { return math.Round(x*10) / 10 }
