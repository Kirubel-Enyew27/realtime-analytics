package metrics

import (
	"encoding/json"
	"fmt"
	"realtime-analytics/internal/models"
	"sync"
	"time"
)

var mu sync.Mutex
var eventCount int
var totalValue float64
var minValue float64
var maxValue float64
var lastEvent *models.Event
var recentEvents []models.Event
var eventTimes []time.Time
var typeCounts = map[string]int{}
var typeTotals = map[string]float64{}
var series []seriesPoint

const recentEventsLimit = 20
const epsWindowSeconds = 10
const seriesWindowSeconds = 60

type seriesPoint struct {
	Second time.Time
	Count  int
	Total  float64
}

func ProcessEvent(data []byte) {
	var e models.Event
	if err := json.Unmarshal(data, &e); err != nil {
		fmt.Println("failed to parse event:", err)
		return
	}

	mu.Lock()
	defer mu.Unlock()
	eventCount++
	totalValue += e.Value
	if eventCount == 1 {
		minValue = e.Value
		maxValue = e.Value
	} else {
		if e.Value < minValue {
			minValue = e.Value
		}
		if e.Value > maxValue {
			maxValue = e.Value
		}
	}
	lastEvent = &e
	typeCounts[e.Type]++
	typeTotals[e.Type] += e.Value

	recentEvents = append(recentEvents, e)
	if len(recentEvents) > recentEventsLimit {
		recentEvents = recentEvents[len(recentEvents)-recentEventsLimit:]
	}

	now := time.Now()
	eventTimes = append(eventTimes, now)
	cutoff := now.Add(-epsWindowSeconds * time.Second)
	pruned := eventTimes[:0]
	for _, t := range eventTimes {
		if t.After(cutoff) {
			pruned = append(pruned, t)
		}
	}
	eventTimes = pruned

	sec := now.Truncate(time.Second)
	if len(series) == 0 || !series[len(series)-1].Second.Equal(sec) {
		series = append(series, seriesPoint{Second: sec, Count: 1, Total: e.Value})
	} else {
		series[len(series)-1].Count++
		series[len(series)-1].Total += e.Value
	}
	seriesCutoff := now.Add(-seriesWindowSeconds * time.Second)
	prunedSeries := series[:0]
	for _, p := range series {
		if p.Second.After(seriesCutoff) || p.Second.Equal(seriesCutoff) {
			prunedSeries = append(prunedSeries, p)
		}
	}
	series = prunedSeries

	fmt.Printf("Processed Event: #%d | Total Value: %.2f\n", eventCount, totalValue)
}
