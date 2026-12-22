package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// Duration is a time.Duration written as a Go duration string ("30s").
type Duration time.Duration

// Std returns the value as a time.Duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

func (d Duration) String() string { return time.Duration(d).String() }

// UnmarshalYAML reads a Go duration string such as 30s.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	parsed, err := time.ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", node.Line, err)
	}
	*d = Duration(parsed)
	return nil
}

// MarshalYAML writes the value as a Go duration string.
func (d Duration) MarshalYAML() (any, error) { return d.String(), nil }

// ByteSize is a size in bytes, written as an integer with an optional KiB,
// MiB or GiB suffix.
type ByteSize int64

var byteUnits = []struct {
	suffix     string
	multiplier int64
}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}}

func (b ByteSize) String() string {
	for _, unit := range byteUnits {
		if b != 0 && int64(b)%unit.multiplier == 0 {
			return fmt.Sprintf("%d%s", int64(b)/unit.multiplier, unit.suffix)
		}
	}
	return strconv.FormatInt(int64(b), 10)
}

// UnmarshalYAML reads a byte count with an optional KiB, MiB or GiB suffix.
func (b *ByteSize) UnmarshalYAML(node *yaml.Node) error {
	text := strings.TrimSpace(node.Value)
	multiplier := int64(1)
	for _, unit := range byteUnits {
		if number, found := strings.CutSuffix(text, unit.suffix); found {
			text, multiplier = strings.TrimSpace(number), unit.multiplier
			break
		}
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 0 {
		return fmt.Errorf("line %d: invalid byte size %q", node.Line, node.Value)
	}
	*b = ByteSize(value * multiplier)
	return nil
}

// MarshalYAML writes the value in the largest unit that divides it.
func (b ByteSize) MarshalYAML() (any, error) { return b.String(), nil }
