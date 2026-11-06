package frontend

import (
	"bytes"
	"encoding/binary"
	"strings"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/model"
)

// Refusal is a startup the frontend answers with a FATAL error.
type Refusal struct {
	Code    string
	Message string
}

// startupRequest is a decoded StartupMessage.
type startupRequest struct {
	info model.StartupInfo
	// unrecognized holds the _pq_ option names, stripped before forwarding.
	unrecognized []string
}

// needsNegotiation reports whether the client asked for more than the proxy
// speaks: a minor version above 0 or protocol options.
func (r startupRequest) needsNegotiation() bool {
	return r.info.ProtocolMinor > 0 || len(r.unrecognized) > 0
}

// parseStartup decodes a StartupMessage body (after the length). It's
// decoded by hand: pgproto3 rejects minor versions other than 0 and 2, and
// the proxy has to answer those with NegotiateProtocolVersion.
func parseStartup(body []byte) (startupRequest, *Refusal) {
	if len(body) < 4 {
		return startupRequest{}, &Refusal{Code: "08P01", Message: "invalid startup packet layout"}
	}
	version := binary.BigEndian.Uint32(body[:4])
	if version>>16 != 3 {
		return startupRequest{}, &Refusal{Code: "0A000", Message: "unsupported frontend protocol"}
	}
	request := startupRequest{info: model.StartupInfo{ProtocolMinor: uint16(version & 0xffff)}}
	rest := body[4:]
	for {
		name, afterName, ok := cutString(rest)
		if !ok {
			return startupRequest{}, &Refusal{Code: "08P01", Message: "invalid startup packet layout"}
		}
		if name == "" {
			break
		}
		value, afterValue, ok := cutString(afterName)
		if !ok {
			return startupRequest{}, &Refusal{Code: "08P01", Message: "invalid startup packet layout"}
		}
		rest = afterValue
		switch {
		case strings.HasPrefix(name, "_pq_."):
			request.unrecognized = append(request.unrecognized, name)
		case name == "replication" && !isFalse(value):
			return startupRequest{}, &Refusal{Code: "0A000", Message: "replication connections aren't supported through the proxy"}
		default:
			request.info.Parameters = append(request.info.Parameters, model.Setting{Name: name, Value: value})
			if name == "options" {
				request.info.Options = parseOptions(value)
			}
		}
	}
	return request, nil
}

// EncodeStartup builds the StartupMessage the session sends the primary:
// protocol 3.0 with the client's parameters, _pq_ options removed.
func EncodeStartup(info model.StartupInfo) ([]byte, error) {
	parameters := make(map[string]string, len(info.Parameters))
	for _, parameter := range info.Parameters {
		parameters[parameter.Name] = parameter.Value
	}
	return (&pgproto3.StartupMessage{ProtocolVersion: pgproto3.ProtocolVersion30, Parameters: parameters}).Encode(nil)
}

func encodeNegotiation(unrecognized []string) ([]byte, error) {
	return (&pgproto3.NegotiateProtocolVersion{NewestMinorProtocol: 0, UnrecognizedOptions: unrecognized}).Encode(nil)
}

// EncodeFatal builds a FATAL ErrorResponse.
func EncodeFatal(code, message string) []byte {
	encoded, err := (&pgproto3.ErrorResponse{
		Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: code, Message: message,
	}).Encode(nil)
	if err != nil {
		// Encoding fails only for messages over 1 GiB.
		panic(err)
	}
	return encoded
}

func cutString(source []byte) (string, []byte, bool) {
	end := bytes.IndexByte(source, 0)
	if end < 0 {
		return "", nil, false
	}
	return string(source[:end]), source[end+1:], true
}

func isFalse(value string) bool {
	switch strings.ToLower(value) {
	case "false", "off", "no", "0":
		return true
	}
	return false
}

// parseOptions splits the options startup parameter the way Postgres does
// (pg_split_opts: whitespace separates arguments, a backslash escapes the
// next character) and returns the -c name=value and --name=value pairs,
// with dashes in names turned into underscores as ParseLongOption does. An
// argument it can't read as a setting is returned with an empty Name and the
// argument as Value, so the classifier can taint the session.
func parseOptions(text string) []model.Setting {
	arguments := splitOptions(text)
	settings := []model.Setting{}
	for i := 0; i < len(arguments); i++ {
		argument := arguments[i]
		var pair string
		switch {
		case argument == "-c" && i+1 < len(arguments):
			i++
			pair = arguments[i]
		case strings.HasPrefix(argument, "-c") && len(argument) > 2:
			pair = argument[2:]
		case strings.HasPrefix(argument, "--") && len(argument) > 2:
			pair = argument[2:]
		default:
			settings = append(settings, model.Setting{Value: argument})
			continue
		}
		name, value, hasValue := strings.Cut(pair, "=")
		if !hasValue || name == "" {
			settings = append(settings, model.Setting{Value: argument})
			continue
		}
		settings = append(settings, model.Setting{Name: strings.ReplaceAll(name, "-", "_"), Value: value})
	}
	return settings
}

func splitOptions(text string) []string {
	arguments := []string{}
	var current strings.Builder
	hasCurrent := false
	isEscaped := false
	for _, character := range text {
		switch {
		case isEscaped:
			current.WriteRune(character)
			isEscaped = false
		case character == '\\':
			isEscaped = true
			hasCurrent = true
		case character == ' ' || character == '\t' || character == '\n' || character == '\r':
			if hasCurrent {
				arguments = append(arguments, current.String())
				current.Reset()
				hasCurrent = false
			}
		default:
			current.WriteRune(character)
			hasCurrent = true
		}
	}
	if hasCurrent {
		arguments = append(arguments, current.String())
	}
	return arguments
}
