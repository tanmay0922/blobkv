// Package payload generates realistic test values: JSON chart layouts like
// the ones a trading app saves (studies, drawings, styles), with random
// prices, timestamps and IDs.
//
// Benchmarks need realistic data because compression results depend on it
// entirely. redis-benchmark's default payload is "xxxx…", which compresses
// about 1000× and would make compression look far better than it is; pure
// random bytes would make it look useless. Real JSON is in between.
package payload

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
)

var (
	symbols   = []string{"NSE:NIFTY50", "NSE:BANKNIFTY", "NSE:RELIANCE", "NSE:INFY", "NSE:TCS", "NSE:HDFCBANK", "BSE:SENSEX"}
	intervals = []string{"1", "3", "5", "15", "30", "60", "D", "W"}
	studies   = []string{"RSI", "MACD", "EMA", "SMA", "BollingerBands", "VWAP", "SuperTrend", "ATR", "Stochastic"}
	drawings  = []string{"trendline", "horizontal_line", "fib_retracement", "rectangle", "text", "arrow", "parallel_channel"}
	colors    = []string{"#2962FF", "#FF6D00", "#00C853", "#D50000", "#AA00FF", "#FFD600", "#00B8D4", "#787B86"}
)

type point struct {
	Time  int64   `json:"t"`
	Price float64 `json:"p"`
}

type style struct {
	Color     string  `json:"color"`
	Width     int     `json:"linewidth"`
	LineStyle int     `json:"linestyle"`
	Opacity   float64 `json:"transparency"`
	Visible   bool    `json:"visible"`
}

type study struct {
	ID     string         `json:"id"`
	Type   string         `json:"type"`
	Inputs map[string]any `json:"inputs"`
	Styles []style        `json:"styles"`
	Pane   int            `json:"pane"`
}

type drawing struct {
	ID     string  `json:"id"`
	Type   string  `json:"type"`
	Points []point `json:"points"`
	Style  style   `json:"style"`
	Text   string  `json:"text,omitempty"`
	Locked bool    `json:"locked"`
}

type layout struct {
	Version  int       `json:"version"`
	UserID   string    `json:"user_id"`
	Symbol   string    `json:"symbol"`
	Interval string    `json:"interval"`
	Theme    string    `json:"theme"`
	Updated  int64     `json:"updated_at"`
	Studies  []study   `json:"studies"`
	Drawings []drawing `json:"drawings"`
}

// Layout returns a JSON chart layout of roughly size bytes (at least a few
// hundred). The same seed always gives the same output.
func Layout(seed uint64, size int) []byte {
	r := rand.New(rand.NewPCG(seed, 0x5eed))
	pick := func(list []string) string { return list[r.IntN(len(list))] }
	sty := func() style {
		return style{Color: pick(colors), Width: 1 + r.IntN(4), LineStyle: r.IntN(3), Opacity: float64(r.IntN(100)) / 100, Visible: r.IntN(10) > 0}
	}
	base := 1_733_000_000 + r.Int64N(10_000_000)
	price := 1000 + r.Float64()*24000

	l := layout{
		Version:  3,
		UserID:   fmt.Sprintf("ZX%05d", r.IntN(100000)),
		Symbol:   pick(symbols),
		Interval: pick(intervals),
		Theme:    []string{"dark", "light"}[r.IntN(2)],
		Updated:  base,
	}
	for i := 0; i < 2+r.IntN(5); i++ {
		l.Studies = append(l.Studies, study{
			ID:     fmt.Sprintf("study_%d_%x", i, r.Uint32()),
			Type:   pick(studies),
			Inputs: map[string]any{"length": 5 + r.IntN(50), "source": "close", "offset": r.IntN(3)},
			Styles: []style{sty(), sty()},
			Pane:   r.IntN(3),
		})
	}

	// Add drawings until the layout reaches the requested size.
	out, _ := json.Marshal(l)
	for i := 0; len(out) < size; i++ {
		for j := 0; j < 20; j++ { // add in groups to avoid re-encoding constantly
			d := drawing{ID: fmt.Sprintf("draw_%d_%x", i*20+j, r.Uint32()), Type: pick(drawings), Style: sty(), Locked: r.IntN(5) == 0}
			for k := 0; k < 2+r.IntN(3); k++ {
				d.Points = append(d.Points, point{Time: base - r.Int64N(5_000_000), Price: round2(price * (0.9 + r.Float64()*0.2))})
			}
			if d.Type == "text" {
				d.Text = fmt.Sprintf("Support near %.2f", d.Points[0].Price)
			}
			l.Drawings = append(l.Drawings, d)
		}
		out, _ = json.Marshal(l)
	}
	return out
}

func round2(f float64) float64 { return float64(int64(f*100)) / 100 }
