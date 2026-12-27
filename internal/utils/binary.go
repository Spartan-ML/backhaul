package utils

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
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
