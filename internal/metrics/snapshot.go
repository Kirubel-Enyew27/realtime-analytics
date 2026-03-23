package metrics

import (
	"realtime-analytics/internal/models"
	"time"
)

type Snapshot struct {
	EventCount     int          `json:"event_count"`
	TotalValue     float64      `json:"total_value"`
	AverageValue   float64      `json:"average_value"`
	MinValue       float64      `json:"min_value"`
	MaxValue       float64      `json:"max_value"`
	EventsPerSec   float64      `json:"events_per_sec"`
	LastEventTime  string       `json:"last_event_time"`
	LastEvent      *EventDigest `json:"last_event"`
	RecentEvents   []EventDigest `json:"recent_events"`
	TypeCounts     map[string]int `json:"type_counts"`
	TypeTotals     map[string]float64 `json:"type_totals"`
	Series         []SeriesPoint `json:"series"`
}

type EventDigest struct {
	ID        string  `json:"id"`
	Type      string  `json:"type"`
	Value     float64 `json:"value"`
	CreatedAt string  `json:"created_at"`
}

type SeriesPoint struct {
	Second string  `json:"second"`
	Count  int     `json:"count"`
	Total  float64 `json:"total"`
}

func GetSnapshot() Snapshot {
	mu.Lock()
	defer mu.Unlock()
	avg := 0.0
	if eventCount > 0 {
		avg = totalValue / float64(eventCount)
	}
	eps := 0.0
	if len(eventTimes) > 0 {
		eps = float64(len(eventTimes)) / epsWindowSeconds
	}

	var lastTime string
	var lastDigest *EventDigest
	if lastEvent != nil {
		lastTime = lastEvent.CreatedAt.Format(time.RFC3339)
		d := toDigest(*lastEvent)
		lastDigest = &d
	}

	digests := make([]EventDigest, 0, len(recentEvents))
	for _, e := range recentEvents {
		digests = append(digests, toDigest(e))
	}
	counts := make(map[string]int, len(typeCounts))
	for k, v := range typeCounts {
		counts[k] = v
	}
	totals := make(map[string]float64, len(typeTotals))
	for k, v := range typeTotals {
		totals[k] = v
	}
	seriesOut := make([]SeriesPoint, 0, len(series))
	for _, p := range series {
		seriesOut = append(seriesOut, SeriesPoint{
			Second: p.Second.Format("15:04:05"),
			Count:  p.Count,
			Total:  p.Total,
		})
	}
	return Snapshot{
		EventCount:    eventCount,
		TotalValue:    totalValue,
		AverageValue:  avg,
		MinValue:      minValue,
		MaxValue:      maxValue,
		EventsPerSec:  eps,
		LastEventTime: lastTime,
		LastEvent:     lastDigest,
		RecentEvents:  digests,
		TypeCounts:    counts,
		TypeTotals:    totals,
		Series:        seriesOut,
	}
}

func toDigest(e models.Event) EventDigest {
	return EventDigest{
		ID:        e.ID,
		Type:      e.Type,
		Value:     e.Value,
		CreatedAt: e.CreatedAt.Format(time.RFC3339),
	}
}
