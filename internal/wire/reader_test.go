package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"testing/iotest"
	"time"
)

func typedMessage(messageType byte, body []byte) []byte {
	message := make([]byte, HeaderSize+len(body))
	message[0] = messageType
	binary.BigEndian.PutUint32(message[1:HeaderSize], uint32(len(body)+4))
	copy(message[HeaderSize:], body)
	return message
}

func startupMessage(body []byte) []byte {
	message := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(message[:4], uint32(len(body)+4))
	copy(message[4:], body)
	return message
}

// relayAll reads every message from reader and writes the original bytes,
// copying large ones through, as a relay loop does.
func relayAll(t *testing.T, reader *Reader) []byte {
	t.Helper()
	var relayed bytes.Buffer
	for {
		message, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return relayed.Bytes()
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		relayed.Write(message.Raw)
		if err := reader.CopyRest(&relayed); err != nil {
			t.Fatalf("CopyRest: %v", err)
		}
	}
}

func TestNextSplitAtEveryByte(t *testing.T) {
	stream := concatenate([][]byte{
		typedMessage('Q', []byte("SELECT 1\x00")),
		typedMessage('S', nil),
		typedMessage('D', bytes.Repeat([]byte{7}, 300)),
	})
	for split := 1; split < len(stream); split++ {
		source := io.MultiReader(bytes.NewReader(stream[:split]), bytes.NewReader(stream[split:]))
		relayed := relayAll(t, NewReader(iotest.OneByteReader(source), nil, 1024))
		if !bytes.Equal(relayed, stream) {
			t.Fatalf("split at %d: relayed bytes differ", split)
		}
	}
}

func TestNextLimitBoundary(t *testing.T) {
	const limit = 1000
	atLimit := typedMessage('D', bytes.Repeat([]byte{1}, limit))
	overLimit := typedMessage('D', bytes.Repeat([]byte{2}, limit+1))

	reader := NewReader(bytes.NewReader(append(append([]byte{}, atLimit...), overLimit...)), nil, limit)
	message, err := reader.Next()
	if err != nil || message.IsLarge || message.BodyLength != limit {
		t.Fatalf("message at the limit: large=%v length=%d err=%v", message.IsLarge, message.BodyLength, err)
	}
	if !bytes.Equal(message.Raw, atLimit) {
		t.Fatalf("message at the limit: bytes differ")
	}

	message, err = reader.Next()
	if err != nil || !message.IsLarge || message.BodyLength != limit+1 {
		t.Fatalf("message over the limit: large=%v length=%d err=%v", message.IsLarge, message.BodyLength, err)
	}
	if len(message.Body()) != PrefixSize {
		t.Fatalf("prefix is %d bytes, want %d", len(message.Body()), PrefixSize)
	}
	var rest bytes.Buffer
	if err := reader.CopyRest(&rest); err != nil {
		t.Fatalf("CopyRest: %v", err)
	}
	if !bytes.Equal(append(append([]byte{}, message.Raw...), rest.Bytes()...), overLimit) {
		t.Fatalf("large message bytes differ after CopyRest")
	}
}

func TestNextSkipsUncopiedLargeMessage(t *testing.T) {
	large := typedMessage('D', bytes.Repeat([]byte{3}, 5000))
	small := typedMessage('Z', []byte{'I'})
	reader := NewReader(bytes.NewReader(append(append([]byte{}, large...), small...)), nil, 100)
	if _, err := reader.Next(); err != nil {
		t.Fatal(err)
	}
	message, err := reader.Next()
	if err != nil || message.Type != 'Z' {
		t.Fatalf("after an uncopied large message: type %q err %v", message.Type, err)
	}
}

func TestNextRejectsInvalidLengths(t *testing.T) {
	for _, length := range []uint32{0, 3, MaxMessageLength + 1} {
		header := []byte{'Q', 0, 0, 0, 0}
		binary.BigEndian.PutUint32(header[1:], length)
		_, err := NewReader(bytes.NewReader(header), nil, 1024).Next()
		var framing *FramingError
		if !errors.As(err, &framing) {
			t.Errorf("length %d: got %v, want a FramingError", length, err)
		}
	}
}

func TestNextEOF(t *testing.T) {
	if _, err := NewReader(bytes.NewReader(nil), nil, 1024).Next(); !errors.Is(err, io.EOF) {
		t.Errorf("empty stream: got %v, want io.EOF", err)
	}
	truncated := typedMessage('Q', []byte("SELECT 1\x00"))[:7]
	if _, err := NewReader(bytes.NewReader(truncated), nil, 1024).Next(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated message: got %v, want io.ErrUnexpectedEOF", err)
	}
}

func TestReadStartup(t *testing.T) {
	sslRequest := startupMessage([]byte{0x04, 0xd2, 0x16, 0x2f})
	reader := NewReader(bytes.NewReader(sslRequest), nil, 1024)
	message, err := reader.ReadStartup()
	if err != nil || !bytes.Equal(message.Raw, sslRequest) || !bytes.Equal(message.Body(), sslRequest[4:]) {
		t.Fatalf("ReadStartup: %v", err)
	}

	tooLong := []byte{0, 0, 0x27, 0x11} // 10001
	var framing *FramingError
	if _, err := NewReader(bytes.NewReader(tooLong), nil, 1024).ReadStartup(); !errors.As(err, &framing) {
		t.Errorf("startup length 10001: got %v, want a FramingError", err)
	}
}

func TestDeadlineBeforeMessageWakes(t *testing.T) {
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	defer func() { _ = server.Close() }()
	reader := NewReader(server, server, 1024)

	if err := server.SetReadDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Next(); !errors.Is(err, ErrWoken) {
		t.Fatalf("got %v, want ErrWoken", err)
	}
	if err := server.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	query := typedMessage('Q', []byte("SELECT 1\x00"))
	go func() { _, _ = client.Write(query) }()
	message, err := reader.Next()
	if err != nil || !bytes.Equal(message.Raw, query) {
		t.Fatalf("after the wake-up: %v", err)
	}
}

func TestDeadlineMidMessageContinues(t *testing.T) {
	client, server := net.Pipe()
	defer func() { _ = client.Close() }()
	defer func() { _ = server.Close() }()
	reader := NewReader(server, server, 1024)
	query := typedMessage('Q', []byte("SELECT 1\x00"))

	headerWritten := make(chan struct{})
	go func() {
		_, _ = client.Write(query[:3])
		close(headerWritten)
		time.Sleep(50 * time.Millisecond)
		_, _ = client.Write(query[3:])
	}()
	go func() {
		<-headerWritten
		time.Sleep(10 * time.Millisecond)
		_ = server.SetReadDeadline(time.Now())
	}()
	message, err := reader.Next()
	if err != nil || !bytes.Equal(message.Raw, query) {
		t.Fatalf("a deadline mid-message: got %v, want the whole message", err)
	}
}

func FuzzReader(f *testing.F) {
	f.Add([]byte{}, uint16(64))
	f.Add(typedMessage('Q', []byte("SELECT 1\x00")), uint16(64))
	f.Add(concatenate([][]byte{typedMessage('D', bytes.Repeat([]byte{9}, 600)), typedMessage('Z', []byte{'I'})}), uint16(300))
	f.Add([]byte{'Q', 0, 0, 0, 2}, uint16(64))
	f.Fuzz(func(t *testing.T, stream []byte, maxDecoded uint16) {
		reader := NewReader(bytes.NewReader(stream), nil, int(maxDecoded))
		var relayed bytes.Buffer
		for {
			message, err := reader.Next()
			if err != nil {
				break
			}
			relayed.Write(message.Raw)
			if err := reader.CopyRest(&relayed); err != nil {
				break
			}
		}
		// Whatever was framed comes out unchanged, as a prefix of the input.
		if !bytes.HasPrefix(stream, relayed.Bytes()) {
			t.Fatalf("relayed bytes aren't a prefix of the input")
		}
	})
}

func concatenate(parts [][]byte) []byte {
	return bytes.Join(parts, nil)
}
