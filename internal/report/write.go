package report

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"text/template"
	"time"
)

//go:embed markdown.tmpl
var markdownSource string

// Writer writes one run's reports into a directory.
type Writer struct {
	Dir   string
	RunID string
	// TopN is report.top_n: how many shapes each Markdown list shows.
	TopN int
}

// InterimPath is where WriteInterim writes.
func (w Writer) InterimPath() string {
	return filepath.Join(w.Dir, "report-"+w.RunID+".interim.json")
}

// FinalPaths are where WriteFinal writes the JSON and the Markdown.
func (w Writer) FinalPaths() (jsonPath, markdownPath string) {
	base := filepath.Join(w.Dir, "report-"+w.RunID)
	return base + ".json", base + ".md"
}

// WriteInterim replaces the interim JSON report. It writes a temporary file
// and renames it over the previous one, so a reader, or a crash, only ever
// sees a complete report.
func (w Writer) WriteInterim(report Report) error {
	report.Interim = true
	encoded, err := encodeJSON(report)
	if err != nil {
		return err
	}
	return writeAtomically(w.InterimPath(), encoded)
}

// WriteFinal writes the JSON report, then the Markdown rendered from that
// JSON, and removes the interim report.
func (w Writer) WriteFinal(report Report) error {
	report.Interim = false
	encoded, err := encodeJSON(report)
	if err != nil {
		return err
	}
	jsonPath, markdownPath := w.FinalPaths()
	if err := writeAtomically(jsonPath, encoded); err != nil {
		return err
	}
	var decoded Report
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		return fmt.Errorf("report: decode %s: %w", jsonPath, err)
	}
	markdown, err := RenderMarkdown(decoded, w.TopN)
	if err != nil {
		return err
	}
	if err := writeAtomically(markdownPath, markdown); err != nil {
		return err
	}
	if err := os.Remove(w.InterimPath()); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("report: remove interim report: %w", err)
	}
	return nil
}

func encodeJSON(report Report) ([]byte, error) {
	encoded, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("report: encode: %w", err)
	}
	return append(encoded, '\n'), nil
}

func writeAtomically(path string, data []byte) error {
	file, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("report: %w", err)
	}
	temporary := file.Name()
	_, writeErr := file.Write(data)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	if closeErr := file.Close(); writeErr == nil {
		writeErr = closeErr
	}
	if writeErr == nil {
		writeErr = os.Rename(temporary, path)
	}
	if writeErr != nil {
		_ = os.Remove(temporary)
		return fmt.Errorf("report: write %s: %w", path, writeErr)
	}
	return nil
}

// RenderMarkdown renders the Markdown report. topN bounds the mismatch and
// skipped-shape lists; 0 means 20.
func RenderMarkdown(report Report, topN int) ([]byte, error) {
	if topN <= 0 {
		topN = 20
	}
	view := markdownView{Report: report, TopN: topN}
	var rendered bytes.Buffer
	if err := markdownTemplate.Execute(&rendered, view); err != nil {
		return nil, fmt.Errorf("report: render: %w", err)
	}
	return rendered.Bytes(), nil
}

var markdownTemplate = template.Must(template.New("report").Funcs(template.FuncMap{
	"pct":      percent,
	"cell":     tableCell,
	"fence":    codeFence,
	"row":      rowMarkdown,
	"code":     codeSpan,
	"byCount":  byCount,
	"time":     func(at time.Time) string { return at.UTC().Format("2006-01-02 15:04:05 UTC") },
	"duration": func(from, to time.Time) string { return to.Sub(from).Round(time.Second).String() },
	"quantile": quantile,
	"total":    histogramTotal,
	"plural":   plural,
	"count":    count,
	"seconds":  seconds,
	"fractionText": func(text string) string {
		fraction, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return text
		}
		return percent(fraction)
	},
	"join": func(names []string) string { return strings.Join(names, ", ") },
}).Parse(markdownSource))

// markdownView is what the template reads: the report and the derived
// lists.
type markdownView struct {
	Report
	TopN int
}

// Mismatches are the failing shapes, busiest first, cut to TopN.
func (v markdownView) Mismatches() []Shape {
	var shapes []Shape
	for _, shape := range v.Shapes {
		if shape.IsFailing {
			shapes = append(shapes, shape)
		}
	}
	return cut(shapes, v.TopN)
}

// FailingCount is the number of failing shapes, before the cut.
func (v markdownView) FailingCount() int {
	count := 0
	for _, shape := range v.Shapes {
		if shape.IsFailing {
			count++
		}
	}
	return count
}

// SkippedShapes are the shapes with the most skipped statements, cut to
// TopN.
func (v markdownView) SkippedShapes() []Shape {
	var shapes []Shape
	for _, shape := range v.Shapes {
		if sumCounts(shape.Counts.Skipped) > 0 {
			shapes = append(shapes, shape)
		}
	}
	slices.SortStableFunc(shapes, func(left, right Shape) int {
		return compareInt64(sumCounts(right.Counts.Skipped), sumCounts(left.Counts.Skipped))
	})
	return cut(shapes, v.TopN)
}

// Skipped is the shape's skipped-statement count.
func (s Shape) Skipped() int64 { return sumCounts(s.Counts.Skipped) }

// Settings lists the run settings sorted by key.
func (v markdownView) Settings() []keyCount {
	keys := make([]string, 0, len(v.Run.Settings))
	for key := range v.Run.Settings {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	settings := make([]keyCount, len(keys))
	for i, key := range keys {
		settings[i] = keyCount{Key: key, Text: v.Run.Settings[key]}
	}
	return settings
}

// IsPass, IsFail and IsNotEnoughEvidence name the verdict for the template.
func (v markdownView) IsPass() bool              { return v.Verdict.Result == "pass" }
func (v markdownView) IsFail() bool              { return v.Verdict.Result == "fail" }
func (v markdownView) IsNotEnoughEvidence() bool { return v.Verdict.Result == "not_enough_evidence" }

func cut(shapes []Shape, limit int) []Shape {
	if len(shapes) > limit {
		return shapes[:limit]
	}
	return shapes
}

func sumCounts(counts map[string]int64) int64 {
	var total int64
	for _, count := range counts {
		total += count
	}
	return total
}

func compareInt64(left, right int64) int {
	switch {
	case left < right:
		return -1
	case left > right:
		return 1
	}
	return 0
}

// keyCount is one entry of a map listed in the Markdown.
type keyCount struct {
	Key   string
	Count int64
	Text  string
}

// byCount lists a count map largest first, then by key.
func byCount(counts map[string]int64) []keyCount {
	entries := make([]keyCount, 0, len(counts))
	for key, count := range counts {
		if count > 0 {
			entries = append(entries, keyCount{Key: key, Count: count})
		}
	}
	slices.SortFunc(entries, func(left, right keyCount) int {
		if byCount := compareInt64(right.Count, left.Count); byCount != 0 {
			return byCount
		}
		return strings.Compare(left.Key, right.Key)
	})
	return entries
}

func percent(fraction float64) string {
	return strconv.FormatFloat(math.Round(fraction*1000)/10, 'f', -1, 64) + "%"
}

// tableCell keeps a value on one line of a Markdown table. A pipe is
// escaped even inside a code span, where GitHub's table parser still reads
// \| as a literal pipe.
func tableCell(text string) string {
	text = strings.ReplaceAll(text, "|", `\|`)
	text = strings.ReplaceAll(text, "\r", " ")
	return strings.ReplaceAll(text, "\n", " ")
}

// codeFence returns a backtick fence longer than any backtick run in text.
func codeFence(text string) string {
	return strings.Repeat("`", max(3, longestBacktickRun(text)+1))
}

func longestBacktickRun(text string) int {
	longest, run := 0, 0
	for _, character := range text {
		if character == '`' {
			run++
			longest = max(longest, run)
			continue
		}
		run = 0
	}
	return longest
}

func rowText(row []*string) string {
	values := make([]string, len(row))
	for i, value := range row {
		if value == nil {
			values[i] = "NULL"
			continue
		}
		values[i] = *value
	}
	return strings.Join(values, ", ")
}

// rowMarkdown writes each value as a code span, so a mask such as
// <integer #2> isn't read as an HTML tag and a value can't add formatting.
// A null is a bare NULL.
func rowMarkdown(row []*string) string {
	values := make([]string, len(row))
	for i, value := range row {
		if value == nil {
			values[i] = "NULL"
			continue
		}
		values[i] = codeSpan(*value)
	}
	return strings.Join(values, ", ")
}

// codeSpan wraps text in more backticks than its longest backtick run,
// padded with spaces when it starts or ends with one.
func codeSpan(text string) string {
	text = strings.ReplaceAll(strings.ReplaceAll(text, "\r", " "), "\n", " ")
	ticks := strings.Repeat("`", longestBacktickRun(text)+1)
	if strings.HasPrefix(text, "`") || strings.HasSuffix(text, "`") || text == "" {
		return ticks + " " + text + " " + ticks
	}
	return ticks + text + ticks
}

func histogramTotal(histogram Histogram) int64 {
	var total int64
	for _, count := range histogram.Counts {
		total += count
	}
	return total
}

// quantile returns the upper bound of the bucket holding quantile q, or a
// note when there are no durations or q is above every bound.
func quantile(histogram Histogram, q float64) string {
	total := histogramTotal(histogram)
	if total == 0 {
		return "n/a"
	}
	rank := min(int64(q*float64(total)), total-1)
	var below int64
	for i, count := range histogram.Counts {
		below += count
		if below <= rank {
			continue
		}
		if i >= len(histogram.Le) {
			return "> " + seconds(histogram.Le[len(histogram.Le)-1])
		}
		return "≤ " + seconds(histogram.Le[i])
	}
	return "n/a"
}

// seconds writes a duration in seconds to about three significant figures:
// 4m43s, 13.8s, 349ms, 1.23ms.
func seconds(value float64) string {
	duration := time.Duration(value * float64(time.Second))
	switch {
	case duration >= time.Minute:
		return duration.Round(time.Second).String()
	case duration >= 10*time.Second:
		return duration.Round(100 * time.Millisecond).String()
	case duration >= time.Second:
		return duration.Round(10 * time.Millisecond).String()
	case duration >= 100*time.Millisecond:
		return duration.Round(time.Millisecond).String()
	case duration >= time.Millisecond:
		return duration.Round(10 * time.Microsecond).String()
	default:
		return duration.Round(time.Microsecond).String()
	}
}

// count writes a whole number with thousands separators: 104,745.
func count(value int64) string {
	digits := strconv.FormatInt(value, 10)
	sign := ""
	if value < 0 {
		sign, digits = "-", digits[1:]
	}
	var grouped strings.Builder
	for i, digit := range digits {
		if i > 0 && (len(digits)-i)%3 == 0 {
			grouped.WriteByte(',')
		}
		grouped.WriteRune(digit)
	}
	return sign + grouped.String()
}

func plural(value int64, singular, pluralForm string) string {
	if value == 1 {
		return "1 " + singular
	}
	return count(value) + " " + pluralForm
}
