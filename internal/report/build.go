package report

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/hrbn/understudy/internal/digest"
	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/outcome"
	"github.com/hrbn/understudy/internal/results"
)

// diffRowLimit is the most rows each side of a diff lists.
const diffRowLimit = 20

// unmappedTypeOID is the OID the shadow path gives a shadow column whose
// user-defined type the primary doesn't have (shadow.unmappedTypeOID).
const unmappedTypeOID = math.MaxUint32

// TypeFormatter is the primary catalog's format_type lookup. Example
// columns carry primary type OIDs on both sides, because the shadow path
// maps the shadow's user-defined types to the primary's.
type TypeFormatter interface {
	FormatType(ctx context.Context, typeOID uint32, typmod int32) (string, error)
}

// Input is everything a report is built from.
type Input struct {
	RunID          string
	PrimaryVersion string
	ShadowVersion  string
	StartedAt      time.Time
	EndedAt        time.Time
	Settings       map[string]string
	IsInterim      bool
	ShowValues     bool
	// CanonicalMaxValueBytes is compare.canonical_max_value_bytes, so the
	// diff compares values as the first pass did.
	CanonicalMaxValueBytes int
	Summary                results.Summary
	Verdict                results.Verdict
	// Types may be nil; columns then show their type OIDs.
	Types TypeFormatter
	// ClientPrimaryTime and RecheckPrimaryTime are the budget's totals;
	// Overhead the proxy's other primary queries, by kind.
	ClientPrimaryTime  time.Duration
	RecheckPrimaryTime time.Duration
	Overhead           map[string]OverheadCount
}

// OverheadCount is one kind of overhead query's count and time.
type OverheadCount struct {
	Queries int64
	Time    time.Duration
}

// NewRunID returns a run ID: the UTC time as 20060102T150405Z, a hyphen and
// 6 hex characters from random.
func NewRunID(now time.Time, random io.Reader) (string, error) {
	var suffix [3]byte
	if _, err := io.ReadFull(random, suffix[:]); err != nil {
		return "", fmt.Errorf("report: run ID: %w", err)
	}
	return now.UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(suffix[:]), nil
}

// NewRunIDNow returns a run ID for the current time.
func NewRunIDNow() (string, error) { return NewRunID(time.Now(), rand.Reader) }

// Build builds the report. ctx bounds the format_type lookups.
func Build(ctx context.Context, input Input) Report {
	builder := &reportBuilder{ctx: ctx, input: input, typeTexts: map[typeKey]string{}}
	return builder.build()
}

type typeKey struct {
	oid    uint32
	typmod int32
}

type reportBuilder struct {
	ctx       context.Context
	input     Input
	typeTexts map[typeKey]string
}

func (b *reportBuilder) build() Report {
	summary, verdict := b.input.Summary, b.input.Verdict
	report := Report{
		SchemaVersion: SchemaVersion,
		Run: Run{
			ID: b.input.RunID, PrimaryVersion: b.input.PrimaryVersion, ShadowVersion: b.input.ShadowVersion,
			StartedAt: b.input.StartedAt.UTC(), EndedAt: b.input.EndedAt.UTC(),
			ShowValues: b.input.ShowValues, Settings: b.input.Settings,
		},
		Interim: b.input.IsInterim,
		Verdict: Verdict{
			Result:        verdict.Result.String(),
			Reasons:       []string{},
			Warnings:      b.warnings(),
			FailingShapes: append([]string{}, verdict.FailingShapes...),
			Thresholds: Thresholds{
				MinSamplesPerShape:    verdict.Config.MinSamplesPerShape,
				MinCoverage:           verdict.Config.MinCoverage,
				MaxUnverifiedFraction: verdict.Config.MaxUnverifiedFraction,
			},
		},
		Counts:      counts(summary.Run),
		Warmup:      counts(summary.Warmup),
		Latency:     Latency{Primary: histogram(summary.PrimaryLatency), Shadow: histogram(summary.ShadowLatency)},
		PrimaryLoad: b.primaryLoad(),
		Shapes:      []Shape{},
	}
	if report.Run.Settings == nil {
		report.Run.Settings = map[string]string{}
	}
	for _, reason := range verdict.Reasons {
		report.Verdict.Reasons = append(report.Verdict.Reasons, string(reason))
	}

	eligible, unknown := summary.Run.ByKind[outcome.Eligible], summary.Run.ByKind[outcome.Unknown]
	report.Coverage = Coverage{
		EligibleKind: eligible, UnknownKind: unknown,
		Covered: verdict.CoveredReads, Fraction: verdict.Coverage,
	}
	if reads := eligible + unknown; reads > 0 {
		report.Coverage.ShadowedShare = float64(summary.Run.Shadowed) / float64(reads)
	}

	report.Candidates = Candidates{
		Total: verdict.Candidates, Unverified: verdict.Unverified,
		UnverifiedFraction: verdict.UnverifiedFraction, ByClass: map[string]int64{},
	}
	failing := map[string]bool{}
	for _, fingerprint := range verdict.FailingShapes {
		failing[fingerprint] = true
	}
	for _, shape := range summary.Shapes {
		for class, count := range shape.Classes {
			if class.IsCandidateEnding() && count > 0 {
				report.Candidates.ByClass[class.String()] += count
			}
		}
		report.Shapes = append(report.Shapes, b.shape(shape, failing[shape.Fingerprint]))
	}
	slices.SortFunc(report.Shapes, func(left, right Shape) int {
		if byFailing := compareBool(right.IsFailing, left.IsFailing); byFailing != 0 {
			return byFailing
		}
		return cmp.Or(cmp.Compare(right.Counts.Seen, left.Counts.Seen), cmp.Compare(left.Fingerprint, right.Fingerprint))
	})
	return report
}

func (b *reportBuilder) primaryLoad() PrimaryLoad {
	load := PrimaryLoad{
		ClientSeconds:  b.input.ClientPrimaryTime.Seconds(),
		RecheckSeconds: b.input.RecheckPrimaryTime.Seconds(),
		Overhead:       []OverheadQueries{},
	}
	if b.input.ClientPrimaryTime > 0 {
		load.RecheckFraction = float64(b.input.RecheckPrimaryTime) / float64(b.input.ClientPrimaryTime)
	}
	elapsed := b.input.EndedAt.Sub(b.input.StartedAt).Seconds()
	for _, kind := range slices.Sorted(maps.Keys(b.input.Overhead)) {
		count := b.input.Overhead[kind]
		queries := OverheadQueries{Kind: kind, Queries: count.Queries, Seconds: count.Time.Seconds()}
		if elapsed > 0 {
			queries.QueriesPerSecond = float64(count.Queries) / elapsed
		}
		load.Overhead = append(load.Overhead, queries)
	}
	return load
}

func compareBool(left, right bool) int {
	switch {
	case left == right:
		return 0
	case left:
		return 1
	}
	return -1
}

// warnings are the store's warnings, plus one per class that warns without
// failing.
func (b *reportBuilder) warnings() []string {
	warnings := append([]string{}, b.input.Summary.Warnings...)
	var representationShapes, representationReads int64
	for _, shape := range b.input.Summary.Shapes {
		if count := shape.Classes[outcome.Representation]; count > 0 {
			representationShapes++
			representationReads += count
		}
	}
	if representationShapes > 0 {
		warnings = append(warnings, fmt.Sprintf(
			"%s in %s returned the same values in a different text form (class representation)",
			plural(representationReads, "shadowed read", "shadowed reads"), plural(representationShapes, "shape", "shapes")))
	}
	return warnings
}

func counts(source results.Counts) Counts {
	result := Counts{
		Seen: source.Seen, Shadowed: source.Shadowed,
		Skipped: map[string]int64{}, Dropped: map[string]int64{},
	}
	for reason, count := range source.Skipped {
		result.Skipped[reason.String()] = count
	}
	for reason, count := range source.Dropped {
		result.Dropped[reason.String()] = count
	}
	return result
}

func histogram(source results.Histogram) Histogram {
	result := Histogram{Le: make([]float64, len(source.Bounds)), Counts: slices.Clone(source.Counts)}
	for i, bound := range source.Bounds {
		result.Le[i] = bound.Seconds()
	}
	if result.Counts == nil {
		result.Counts = make([]int64, len(source.Bounds)+1)
	}
	return result
}

func (b *reportBuilder) shape(source results.Shape, isFailing bool) Shape {
	shape := Shape{
		Fingerprint: source.Fingerprint, SQL: source.SQL, IsFailing: isFailing,
		Counts: counts(source.Counts), Classes: map[string]int64{},
	}
	for class, count := range source.Classes {
		if count > 0 {
			shape.Classes[class.String()] = count
		}
	}
	for _, class := range slices.Sorted(maps.Keys(source.Examples)) {
		for _, example := range source.Examples[class] {
			built := b.example(class, example)
			// A column change usually looks the same on every execution, so
			// its kept examples are often copies.
			if slices.ContainsFunc(shape.Examples, func(kept Example) bool { return reflect.DeepEqual(kept, built) }) {
				continue
			}
			shape.Examples = append(shape.Examples, built)
		}
	}
	return shape
}

func (b *reportBuilder) example(class outcome.Class, source results.Example) Example {
	primary, shadow := source.Primary, source.Shadow
	example := Example{
		Class:           class.String(),
		PrimaryRowCount: primary.Digest.RowCount, ShadowRowCount: shadow.Digest.RowCount,
		PrimarySQLSTATE: failedState(primary.SQLSTATE), ShadowSQLSTATE: failedState(shadow.SQLSTATE),
		Truncated: source.IsTruncated,
	}
	if class == outcome.ColumnShape {
		example.Columns = b.columnChanges(primary.Digest.Columns, shadow.Digest.Columns)
		return example
	}
	for _, column := range primary.Digest.Columns {
		example.ColumnNames = append(example.ColumnNames, column.Name)
	}
	masks := newValueMasks(b, b.input.CanonicalMaxValueBytes)
	example.PrimaryRows = b.renderRows(masks, primary.Digest.Columns, primary.Rows)
	example.ShadowRows = b.renderRows(masks, shadow.Digest.Columns, shadow.Rows)
	if len(primary.Rows) > 0 || len(shadow.Rows) > 0 {
		onlyPrimary, onlyShadow, isCut := digest.RowDifference(primary.Digest.Columns, shadow.Digest.Columns,
			primary.Rows, shadow.Rows, b.input.CanonicalMaxValueBytes, diffRowLimit)
		example.Diff = &Diff{
			OnlyPrimary: emptyIfNil(b.renderRows(masks, primary.Digest.Columns, onlyPrimary)),
			OnlyShadow:  emptyIfNil(b.renderRows(masks, shadow.Digest.Columns, onlyShadow)),
		}
		example.Truncated = example.Truncated || isCut
	}
	return example
}

func emptyIfNil(rows [][]*string) [][]*string {
	if rows == nil {
		return [][]*string{}
	}
	return rows
}

func failedState(state model.SQLSTATE) string {
	if !state.Failed() {
		return ""
	}
	return string(state)
}

func (b *reportBuilder) columnChanges(primary, shadow []model.Column) []ColumnChange {
	changes := make([]ColumnChange, 0, max(len(primary), len(shadow)))
	for i := range max(len(primary), len(shadow)) {
		var change ColumnChange
		switch {
		case i >= len(shadow):
			change = ColumnChange{Name: primary[i].Name, PrimaryType: b.typeText(primary[i]), ShadowType: "(no column)"}
		case i >= len(primary):
			change = ColumnChange{Name: shadow[i].Name, PrimaryType: "(no column)", ShadowType: b.typeText(shadow[i])}
		default:
			name := primary[i].Name
			if shadow[i].Name != name {
				name += " / " + shadow[i].Name
			}
			change = ColumnChange{
				Name: name, PrimaryType: b.typeText(primary[i]), ShadowType: b.typeText(shadow[i]),
				IsChanged: !primary[i].SameShape(shadow[i]),
			}
		}
		if i >= len(primary) || i >= len(shadow) {
			change.IsChanged = true
		}
		changes = append(changes, change)
	}
	return changes
}

// typeText is the column's type as format_type prints it, cached per
// report.
func (b *reportBuilder) typeText(column model.Column) string {
	if column.TypeOID == unmappedTypeOID {
		return "(type missing on primary)"
	}
	key := typeKey{column.TypeOID, column.TypeModifier}
	if text, found := b.typeTexts[key]; found {
		return text
	}
	text := "oid " + strconv.FormatUint(uint64(column.TypeOID), 10)
	if b.input.Types != nil {
		if formatted, err := b.input.Types.FormatType(b.ctx, column.TypeOID, column.TypeModifier); err == nil {
			text = formatted
		}
	}
	b.typeTexts[key] = text
	return text
}

func (b *reportBuilder) renderRows(masks *valueMasks, columns []model.Column, rows [][][]byte) [][]*string {
	if len(rows) == 0 {
		return nil
	}
	rendered := make([][]*string, len(rows))
	for i, row := range rows {
		rendered[i] = make([]*string, len(row))
		for j, value := range row {
			if value == nil {
				continue
			}
			column := model.Column{Name: "?" + strconv.Itoa(j+1)}
			if j < len(columns) {
				column = columns[j]
			}
			var text string
			if b.input.ShowValues {
				text = valueText(column, value)
			} else {
				text = masks.mask(j, column, value)
			}
			rendered[i][j] = &text
		}
	}
	return rendered
}

// valueText shows a text-format value as itself and a binary-format one,
// or text that isn't UTF-8, as \x and hex, the way bytea prints.
func valueText(column model.Column, value []byte) string {
	if column.Format == 0 && utf8.Valid(value) {
		return string(value)
	}
	return `\x` + hex.EncodeToString(value)
}

// valueMasks numbers the distinct canonical values of each column of one
// example, across both sides, so two masked values are equal exactly when
// the values were.
type valueMasks struct {
	builder                *reportBuilder
	canonicalMaxValueBytes int
	numberByColumn         map[int]map[string]int
}

func newValueMasks(builder *reportBuilder, canonicalMaxValueBytes int) *valueMasks {
	return &valueMasks{builder: builder, canonicalMaxValueBytes: canonicalMaxValueBytes, numberByColumn: map[int]map[string]int{}}
}

func (m *valueMasks) mask(position int, column model.Column, value []byte) string {
	numbers := m.numberByColumn[position]
	if numbers == nil {
		numbers = map[string]int{}
		m.numberByColumn[position] = numbers
	}
	key := string(digest.CanonicalValue(column, value, m.canonicalMaxValueBytes))
	number, found := numbers[key]
	if !found {
		number = len(numbers) + 1
		numbers[key] = number
	}
	return fmt.Sprintf("<%s #%d>", m.builder.typeText(column), number)
}
