package resp

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	SimpleString = '+'
	Error        = '-'
	Integer      = ':'
	BulkString   = '$'
	Array        = '*'
)

type Value struct {
	Type  byte
	Str   string
	Num   int64
	Array []Value
	Null  bool
}

func SimpleStringVal(s string) Value {
	return Value{Type: SimpleString, Str: s}
}

func ErrorVal(msg string) Value {
	return Value{Type: Error, Str: msg}
}

func IntegerVal(n int64) Value {
	return Value{Type: Integer, Num: n}
}

func BulkStringVal(s string) Value {
	return Value{Type: BulkString, Str: s}
}

func NullBulkString() Value {
	return Value{Type: BulkString, Null: true}
}

func ArrayVal(vals []Value) Value {
	return Value{Type: Array, Array: vals}
}

func NullArray() Value {
	return Value{Type: Array, Null: true}
}

func (v Value) Marshal() []byte {
	switch v.Type {
	case SimpleString:
		return []byte(fmt.Sprintf("+%s\r\n", v.Str))
	case Error:
		return []byte(fmt.Sprintf("-%s\r\n", v.Str))
	case Integer:
		return []byte(fmt.Sprintf(":%d\r\n", v.Num))
	case BulkString:
		if v.Null {
			return []byte("$-1\r\n")
		}
		return []byte(fmt.Sprintf("$%d\r\n%s\r\n", len(v.Str), v.Str))
	case Array:
		if v.Null {
			return []byte("*-1\r\n")
		}
		var sb strings.Builder
		sb.WriteString(fmt.Sprintf("*%d\r\n", len(v.Array)))
		for _, elem := range v.Array {
			sb.Write(elem.Marshal())
		}
		return []byte(sb.String())
	default:
		return []byte("-ERR unknown RESP type\r\n")
	}
}

func (v Value) String() string {
	switch v.Type {
	case SimpleString:
		return fmt.Sprintf("SimpleString(%q)", v.Str)
	case Error:
		return fmt.Sprintf("Error(%q)", v.Str)
	case Integer:
		return fmt.Sprintf("Integer(%d)", v.Num)
	case BulkString:
		if v.Null {
			return "BulkString(nil)"
		}
		return fmt.Sprintf("BulkString(%q)", v.Str)
	case Array:
		if v.Null {
			return "Array(nil)"
		}
		elems := make([]string, len(v.Array))
		for i, e := range v.Array {
			elems[i] = e.String()
		}
		return fmt.Sprintf("Array[%s]", strings.Join(elems, ", "))
	}
	return "Unknown"
}

func (v Value) ToCommandArgs() (string, []Value) {
	if v.Type != Array || len(v.Array) == 0 {
		return "", nil
	}
	cmd := strings.ToUpper(v.Array[0].Str)
	return cmd, v.Array[1:]
}

func InlineToArgs(line string) (string, []Value) {
	parts := strings.Fields(line)
	if len(parts) == 0 {
		return "", nil
	}
	cmd := strings.ToUpper(parts[0])
	args := make([]Value, 0, len(parts)-1)
	for _, p := range parts[1:] {
		args = append(args, BulkStringVal(p))
	}
	return cmd, args
}

func ArgsToArray(cmd string, args []Value) Value {
	elems := make([]Value, 0, 1+len(args))
	elems = append(elems, BulkStringVal(cmd))
	elems = append(elems, args...)
	return ArrayVal(elems)
}

func ParseInt(v Value) (int64, error) {
	return strconv.ParseInt(v.Str, 10, 64)
}
