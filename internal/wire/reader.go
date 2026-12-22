// Package wire frames the Postgres v3 protocol. It reads whole messages and
// hands back their original bytes, so a relay can forward exactly what it
// received. It decodes nothing: the same type byte means different messages
// in each direction, so decoding belongs to the caller.
package wire

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

const (
	// HeaderSize is the type byte plus the 4-byte length.
	HeaderSize = 5
	// MaxMessageLength is the largest length field accepted, 1 GiB. Postgres
	// itself caps most messages well below this.
	MaxMessageLength = 1 << 30
	// MaxStartupLength matches Postgres's MAX_STARTUP_PACKET_LENGTH.
	MaxStartupLength = 10000
	// PrefixSize is how much of a large message's body the caller sees.
	PrefixSize = 256
	// CopyChunkSize is the buffer size for copying a large message through.
	CopyChunkSize = 32 << 10

	readBufferSize = 32 << 10
)

// ErrWoken means a read deadline fired before the first byte of a message.
// The caller set the deadline to wake the reading goroutine; no bytes were
// consumed, and the next call reads the same message from the start.
var ErrWoken = errors.New("wire: woken before a message started")

// FramingError means the stream can't be split into messages. The session
// has to close: there's no way to find the next message boundary.
type FramingError struct {
	Type   byte
	Length int64
}

func (e *FramingError) Error() string {
	if e.Type == 0 {
		return fmt.Sprintf("wire: invalid startup message length %d", e.Length)
	}
	return fmt.Sprintf("wire: invalid length %d for message type %q", e.Length, e.Type)
}

// DeadlineSetter is the part of net.Conn the reader needs to clear a read
// deadline that fires in the middle of a message.
type DeadlineSetter interface {
	SetReadDeadline(t time.Time) error
}

// Message is one framed message. Raw holds its original bytes: the whole
// message, or for a large message only the header and the first PrefixSize
// bytes of the body, with the rest left for CopyRest. Raw is reused by the
// next call to Next or ReadStartup.
type Message struct {
	Type byte
	// BodyLength is the length field minus its own 4 bytes.
	BodyLength int
	Raw        []byte
	IsLarge    bool
}

// Body returns the message body, or for a large message its prefix.
func (m Message) Body() []byte {
	if m.Type == 0 {
		return m.Raw[4:]
	}
	return m.Raw[HeaderSize:]
}

// Reader frames messages from one side of a connection.
type Reader struct {
	source     *bufio.Reader
	hooked     *hookedSource
	deadline   DeadlineSetter
	maxDecoded int
	raw        []byte
	copyBuffer []byte
	// remaining counts the bytes of a large message not yet copied.
	remaining int64
}

// NewReader frames messages from source. Messages with a body up to
// maxDecoded bytes are read whole; larger ones are returned as a prefix and
// copied with CopyRest. deadline may be nil, in which case a timeout is
// returned as an ordinary error.
func NewReader(source io.Reader, deadline DeadlineSetter, maxDecoded int) *Reader {
	hooked := &hookedSource{source: source}
	return &Reader{
		source:     bufio.NewReaderSize(hooked, readBufferSize),
		hooked:     hooked,
		deadline:   deadline,
		maxDecoded: maxDecoded,
	}
}

// SetBeforeRead installs a hook that runs before every read from the
// source, which happens only when the reader's buffer is empty. A relay uses
// it to flush the other side's writer: writes are batched while input is
// buffered and flushed before the reader waits for more. Set it before the
// first read that should use it; it isn't safe to change concurrently.
func (r *Reader) SetBeforeRead(hook func() error) { r.hooked.beforeRead = hook }

type hookedSource struct {
	source     io.Reader
	beforeRead func() error
}

func (h *hookedSource) Read(target []byte) (int, error) {
	if h.beforeRead != nil {
		if err := h.beforeRead(); err != nil {
			return 0, err
		}
	}
	return h.source.Read(target)
}

// Buffered returns how many bytes have been read from the source but not
// yet returned. The frontend checks it after a startup message, because a
// client must wait for the server before sending more.
func (r *Reader) Buffered() int { return r.source.Buffered() }

// ReadStartup reads an untyped, length-prefixed message: SSLRequest,
// GSSENCRequest, CancelRequest or StartupMessage.
func (r *Reader) ReadStartup() (Message, error) {
	if err := r.finishLarge(); err != nil {
		return Message{}, err
	}
	r.raw = grow(r.raw, 4)
	if err := r.fill(r.raw[:4], true); err != nil {
		return Message{}, err
	}
	length := int64(binary.BigEndian.Uint32(r.raw[:4]))
	if length < 8 || length > MaxStartupLength {
		return Message{}, &FramingError{Length: length}
	}
	r.raw = grow(r.raw, int(length))
	if err := r.fill(r.raw[4:length], false); err != nil {
		return Message{}, err
	}
	return Message{BodyLength: int(length) - 4, Raw: r.raw[:length]}, nil
}

// Next reads the next typed message. Call CopyRest before the next call when
// the message is large; Next does it, discarding the bytes, if the caller
// didn't.
func (r *Reader) Next() (Message, error) {
	if err := r.finishLarge(); err != nil {
		return Message{}, err
	}
	r.raw = grow(r.raw, HeaderSize)
	if err := r.fill(r.raw[:HeaderSize], true); err != nil {
		return Message{}, err
	}
	messageType := r.raw[0]
	length := int64(binary.BigEndian.Uint32(r.raw[1:HeaderSize]))
	if length < 4 || length > MaxMessageLength {
		return Message{}, &FramingError{Type: messageType, Length: length}
	}
	bodyLength := int(length) - 4
	if bodyLength <= r.maxDecoded {
		r.raw = grow(r.raw, HeaderSize+bodyLength)
		if err := r.fill(r.raw[HeaderSize:HeaderSize+bodyLength], false); err != nil {
			return Message{}, err
		}
		return Message{Type: messageType, BodyLength: bodyLength, Raw: r.raw[:HeaderSize+bodyLength]}, nil
	}
	prefixLength := min(bodyLength, PrefixSize)
	r.raw = grow(r.raw, HeaderSize+prefixLength)
	if err := r.fill(r.raw[HeaderSize:HeaderSize+prefixLength], false); err != nil {
		return Message{}, err
	}
	r.remaining = int64(bodyLength - prefixLength)
	return Message{
		Type: messageType, BodyLength: bodyLength,
		Raw: r.raw[:HeaderSize+prefixLength], IsLarge: true,
	}, nil
}

// CopyRest copies the rest of a large message to destination in chunks of
// CopyChunkSize. It does nothing after a message that wasn't large.
func (r *Reader) CopyRest(destination io.Writer) error {
	if r.copyBuffer == nil && r.remaining > 0 {
		r.copyBuffer = make([]byte, CopyChunkSize)
	}
	for r.remaining > 0 {
		chunk := r.copyBuffer[:min(int64(len(r.copyBuffer)), r.remaining)]
		if err := r.fill(chunk, false); err != nil {
			return err
		}
		r.remaining -= int64(len(chunk))
		if _, err := destination.Write(chunk); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reader) finishLarge() error {
	if r.remaining == 0 {
		return nil
	}
	return r.CopyRest(io.Discard)
}

// fill reads exactly len(target) bytes. A timeout before any byte of a
// message returns ErrWoken. A timeout after that clears the deadline and the
// read goes on, so a wake-up never cuts a message in half.
func (r *Reader) fill(target []byte, isMessageStart bool) error {
	read := 0
	for read < len(target) {
		count, err := r.source.Read(target[read:])
		read += count
		if err == nil {
			continue
		}
		if isTimeout(err) && r.deadline != nil {
			if isMessageStart && read == 0 {
				return ErrWoken
			}
			if clearErr := r.deadline.SetReadDeadline(time.Time{}); clearErr != nil {
				return clearErr
			}
			continue
		}
		if errors.Is(err, io.EOF) && (read > 0 || !isMessageStart) {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	return nil
}

func isTimeout(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func grow(buffer []byte, size int) []byte {
	if cap(buffer) >= size {
		return buffer[:size]
	}
	// Round up to 4 KiB so small messages don't reallocate each time, and
	// keep the buffer at the largest message seen (at most maxDecoded plus
	// the header).
	grown := make([]byte, size, (size+4095)&^4095)
	copy(grown, buffer)
	return grown
}
