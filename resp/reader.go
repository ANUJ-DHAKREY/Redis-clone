package resp

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
)

type Reader struct {
	rd *bufio.Reader
}

func NewReader(r io.Reader) *Reader {
	return &Reader{rd: bufio.NewReaderSize(r, 64*1024)}
}

func (r *Reader) Read() (Value, error) {
	b, err := r.rd.ReadByte()
	if err != nil {
		return Value{}, err
	}

	switch b {
	case SimpleString:
		return r.readSimpleString()
	case Error:
		return r.readError()
	case Integer:
		return r.readInteger()
	case BulkString:
		return r.readBulkString()
	case Array:
		return r.readArray()
	default:
		if err := r.rd.UnreadByte(); err != nil {
			return Value{}, err
		}
		return r.readInline()
	}
}

func (r *Reader) readLine() (string, error) {
	line, err := r.rd.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return "", fmt.Errorf("resp: invalid line ending")
	}
	return line[:len(line)-2], nil
}

func (r *Reader) readSimpleString() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	return Value{Type: SimpleString, Str: line}, nil
}

func (r *Reader) readError() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	return Value{Type: Error, Str: line}, nil
}

func (r *Reader) readInteger() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	n, err := strconv.ParseInt(line, 10, 64)
	if err != nil {
		return Value{}, fmt.Errorf("resp: invalid integer %q", line)
	}
	return Value{Type: Integer, Num: n}, nil
}

func (r *Reader) readBulkString() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	length, err := strconv.Atoi(line)
	if err != nil {
		return Value{}, fmt.Errorf("resp: invalid bulk length %q", line)
	}
	if length < 0 {
		return Value{Type: BulkString, Null: true}, nil
	}
	buf := make([]byte, length+2)
	_, err = io.ReadFull(r.rd, buf)
	if err != nil {
		return Value{}, err
	}
	if buf[length] != '\r' || buf[length+1] != '\n' {
		return Value{}, fmt.Errorf("resp: bulk string not terminated with CRLF")
	}
	return Value{Type: BulkString, Str: string(buf[:length])}, nil
}

func (r *Reader) readArray() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	count, err := strconv.Atoi(line)
	if err != nil {
		return Value{}, fmt.Errorf("resp: invalid array length %q", line)
	}
	if count < 0 {
		return Value{Type: Array, Null: true}, nil
	}
	elems := make([]Value, count)
	for i := 0; i < count; i++ {
		elems[i], err = r.Read()
		if err != nil {
			return Value{}, err
		}
	}
	return Value{Type: Array, Array: elems}, nil
}

func (r *Reader) readInline() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	cmd, args := InlineToArgs(line)
	if cmd == "" {
		return Value{}, fmt.Errorf("resp: empty inline command")
	}
	elems := make([]Value, 0, 1+len(args))
	elems = append(elems, BulkStringVal(cmd))
	elems = append(elems, args...)
	return ArrayVal(elems), nil
}
