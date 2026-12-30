package utils

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
)

const maxBinaryStringLength = 1<<16 - 1

func writeFull(conn net.Conn, data []byte) error {
	for len(data) > 0 {
		n, err := conn.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func validateBinaryString(message string) error {
	if len(message) > maxBinaryStringLength {
		return fmt.Errorf("message is %d bytes; maximum framed message is %d bytes", len(message), maxBinaryStringLength)
	}
	return nil
}

func SendBinaryString(conn interface{}, message string) error {
	if err := validateBinaryString(message); err != nil {
		return err
	}
	c, ok := conn.(net.Conn)
	if !ok {
		return fmt.Errorf("unsupported connection type: %T", conn)
	}
	buf := make([]byte, 2+len(message))
	binary.BigEndian.PutUint16(buf[:2], uint16(len(message)))
	copy(buf[2:], message)
	if err := writeFull(c, buf); err != nil {
		return fmt.Errorf("failed to send message: %w", err)
	}
	return nil
}

func ReceiveBinaryString(conn interface{}) (string, error) {
	c, ok := conn.(net.Conn)
	if !ok {
		return "", fmt.Errorf("unsupported connection type: %T", conn)
	}
	var header [2]byte
	if _, err := io.ReadFull(c, header[:]); err != nil {
		return "", fmt.Errorf("failed to read message length: %w", err)
	}
	message := make([]byte, int(binary.BigEndian.Uint16(header[:])))
	if _, err := io.ReadFull(c, message); err != nil {
		return "", fmt.Errorf("failed to read message: %w", err)
	}
	return string(message), nil
}

func SendBinaryTransportString(conn interface{}, message string, transport byte) error {
	if err := validateBinaryString(message); err != nil {
		return err
	}
	c, ok := conn.(net.Conn)
	if !ok {
		return fmt.Errorf("unsupported connection type: %T", conn)
	}
	buf := make([]byte, 3+len(message))
	binary.BigEndian.PutUint16(buf[:2], uint16(len(message)))
	buf[2] = transport
	copy(buf[3:], message)
	if err := writeFull(c, buf); err != nil {
		return fmt.Errorf("failed to send transport message: %w", err)
	}
	return nil
}

func ReceiveBinaryTransportString(conn interface{}) (string, byte, error) {
	c, ok := conn.(net.Conn)
	if !ok {
		return "", 0, fmt.Errorf("unsupported connection type: %T", conn)
	}
	var header [3]byte
	if _, err := io.ReadFull(c, header[:]); err != nil {
		return "", 0, fmt.Errorf("failed to read transport message header: %w", err)
	}
	message := make([]byte, int(binary.BigEndian.Uint16(header[:2])))
	if _, err := io.ReadFull(c, message); err != nil {
		return "", 0, fmt.Errorf("failed to read transport message: %w", err)
	}
	return string(message), header[2], nil
}

// SendBinaryInt sends a port number as a two-byte big-endian unsigned integer.
func SendBinaryInt(conn net.Conn, port uint16) error {
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], port)
	if err := writeFull(conn, buf[:]); err != nil {
		return fmt.Errorf("failed to send port number %d: %w", port, err)
	}
	return nil
}

func ReceiveBinaryInt(conn net.Conn) (uint16, error) {
	var buf [2]byte
	if _, err := io.ReadFull(conn, buf[:]); err != nil {
		return 0, fmt.Errorf("failed to read port number: %w", err)
	}
	return binary.BigEndian.Uint16(buf[:]), nil
}

func SendBinaryByte(conn interface{}, message byte) error {
	c, ok := conn.(net.Conn)
	if !ok {
		return fmt.Errorf("unsupported connection type: %T", conn)
	}
	buf := [1]byte{message}
	if err := writeFull(c, buf[:]); err != nil {
		return fmt.Errorf("failed to send byte: %w", err)
	}
	return nil
}

func ReceiveBinaryByte(conn net.Conn) (byte, error) {
	var buf [1]byte
	if _, err := io.ReadFull(conn, buf[:]); err != nil {
		return 0, fmt.Errorf("failed to read byte: %w", err)
	}
	return buf[0], nil
}

const MaxControlPayloadSize = 16 * 1024

type ControlMessage struct {
	Code    byte
	Payload []byte
}

// SendControlPayload writes a framed runtime-update command to a stream
// connection. The command byte and payload length are emitted atomically.
func SendControlPayload(conn net.Conn, code byte, payload []byte) error {
	if code != SG_RuntimeUpdate {
		return fmt.Errorf("control payload command %d is not a payload command", code)
	}
	if len(payload) == 0 || len(payload) > MaxControlPayloadSize {
		return fmt.Errorf("control payload size must be between 1 and %d bytes", MaxControlPayloadSize)
	}
	frame := make([]byte, 3+len(payload))
	frame[0] = code
	binary.BigEndian.PutUint16(frame[1:3], uint16(len(payload)))
	copy(frame[3:], payload)
	if err := writeFull(conn, frame); err != nil {
		return fmt.Errorf("failed to send control payload: %w", err)
	}
	return nil
}

func SendControlByteLocked(mu *sync.Mutex, conn net.Conn, code byte) error {
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	return SendBinaryByte(conn, code)
}

func SendControlPayloadLocked(mu *sync.Mutex, conn net.Conn, code byte, payload []byte) error {
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	return SendControlPayload(conn, code, payload)
}

func ReceiveControlMessage(conn net.Conn) (ControlMessage, error) {
	code, err := ReceiveBinaryByte(conn)
	if err != nil {
		return ControlMessage{}, err
	}
	if code != SG_RuntimeUpdate {
		return ControlMessage{Code: code}, nil
	}
	var header [2]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return ControlMessage{}, fmt.Errorf("failed to read control payload length: %w", err)
	}
	length := int(binary.BigEndian.Uint16(header[:]))
	if length == 0 || length > MaxControlPayloadSize {
		return ControlMessage{}, fmt.Errorf("control payload length %d is invalid", length)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return ControlMessage{}, fmt.Errorf("failed to read control payload: %w", err)
	}
	return ControlMessage{Code: code, Payload: payload}, nil
}

// ParseWebSocketControlMessage decodes the equivalent one-frame WebSocket
// representation: one command byte followed by the optional payload.
func ParseWebSocketControlMessage(frame []byte) (ControlMessage, error) {
	if len(frame) == 0 {
		return ControlMessage{}, fmt.Errorf("empty control message")
	}
	message := ControlMessage{Code: frame[0]}
	if message.Code == SG_RuntimeUpdate {
		if len(frame) < 2 || len(frame)-1 > MaxControlPayloadSize {
			return ControlMessage{}, fmt.Errorf("control payload size is invalid")
		}
		message.Payload = append([]byte(nil), frame[1:]...)
		return message, nil
	}
	if len(frame) != 1 {
		return ControlMessage{}, fmt.Errorf("legacy control command %d has unexpected payload", message.Code)
	}
	return message, nil
}

func WebSocketControlFrame(code byte, payload []byte) ([]byte, error) {
	if code != SG_RuntimeUpdate {
		return nil, fmt.Errorf("control payload command %d is not a payload command", code)
	}
	if len(payload) == 0 || len(payload) > MaxControlPayloadSize {
		return nil, fmt.Errorf("control payload size must be between 1 and %d bytes", MaxControlPayloadSize)
	}
	frame := make([]byte, 1+len(payload))
	frame[0] = code
	copy(frame[1:], payload)
	return frame, nil
}

func SendWebSocketControlByteLocked(mu *sync.Mutex, conn interface{ WriteMessage(int, []byte) error }, messageType int, code byte) error {
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	return conn.WriteMessage(messageType, []byte{code})
}

func SendWebSocketControlPayloadLocked(mu *sync.Mutex, conn interface{ WriteMessage(int, []byte) error }, messageType int, code byte, payload []byte) error {
	frame, err := WebSocketControlFrame(code, payload)
	if err != nil {
		return err
	}
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	return conn.WriteMessage(messageType, frame)
}
