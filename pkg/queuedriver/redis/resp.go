package redis

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
)

type respKind byte

const (
	respSimpleString respKind = '+'
	respError        respKind = '-'
	respInteger      respKind = ':'
	respBulkString   respKind = '$'
	respArray        respKind = '*'
)

// RedisError represents a server-side RESP '-' error reply (the wire stream remains synchronized).
type RedisError string

func (e RedisError) Error() string {
	return "redis: " + string(e)
}

type respValue struct {
	kind  respKind
	str   string
	bytes []byte
	num   int64
	array []respValue
	null  bool
}

func (v respValue) asString() (string, error) {
	if v.null {
		return "", nil
	}
	switch v.kind {
	case respSimpleString:
		return v.str, nil
	case respBulkString:
		return string(v.bytes), nil
	case respInteger:
		return strconv.FormatInt(v.num, 10), nil
	default:
		return "", fmt.Errorf("redis: unexpected reply kind %q for string", string(v.kind))
	}
}

func (v respValue) asBytes() ([]byte, error) {
	if v.null {
		return nil, nil
	}
	switch v.kind {
	case respBulkString:
		return v.bytes, nil
	case respSimpleString:
		return []byte(v.str), nil
	case respInteger:
		return []byte(strconv.FormatInt(v.num, 10)), nil
	default:
		return nil, fmt.Errorf("redis: unexpected reply kind %q for bytes", string(v.kind))
	}
}

func (v respValue) asInt64() (int64, error) {
	switch v.kind {
	case respInteger:
		return v.num, nil
	case respBulkString:
		return strconv.ParseInt(string(v.bytes), 10, 64)
	case respSimpleString:
		return strconv.ParseInt(v.str, 10, 64)
	default:
		return 0, fmt.Errorf("redis: unexpected reply kind %q for integer", string(v.kind))
	}
}

func (v respValue) asArray() ([]respValue, error) {
	if v.null {
		return nil, nil
	}
	if v.kind != respArray {
		return nil, fmt.Errorf("redis: unexpected reply kind %q for array", string(v.kind))
	}
	return v.array, nil
}

func (v respValue) asStringSlice() ([]string, error) {
	arr, err := v.asArray()
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		s, err := item.asString()
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

func writeRESPCommand(w *bufio.Writer, args ...any) error {
	if _, err := fmt.Fprintf(w, "*%d\r\n", len(args)); err != nil {
		return err
	}
	for _, arg := range args {
		b, err := formatRESPArg(arg)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "$%d\r\n", len(b)); err != nil {
			return err
		}
		if _, err := w.Write(b); err != nil {
			return err
		}
		if _, err := w.WriteString("\r\n"); err != nil {
			return err
		}
	}
	return w.Flush()
}

func formatRESPArg(arg any) ([]byte, error) {
	switch v := arg.(type) {
	case string:
		return []byte(v), nil
	case []byte:
		return v, nil
	case int:
		return []byte(strconv.Itoa(v)), nil
	case int64:
		return []byte(strconv.FormatInt(v, 10)), nil
	case uint64:
		return []byte(strconv.FormatUint(v, 10)), nil
	case float64:
		return []byte(strconv.FormatFloat(v, 'f', -1, 64)), nil
	default:
		return []byte(fmt.Sprint(v)), nil
	}
}

func readRESPValue(r *bufio.Reader) (respValue, error) {
	line, err := readRESPLine(r)
	if err != nil {
		return respValue{}, err
	}
	if len(line) == 0 {
		return respValue{}, errors.New("redis: empty RESP line")
	}
	kind := respKind(line[0])
	rest := string(line[1:])

	switch kind {
	case respSimpleString:
		return respValue{kind: respSimpleString, str: rest}, nil

	case respError:
		return respValue{kind: respError, str: rest}, RedisError(rest)

	case respInteger:
		n, err := strconv.ParseInt(rest, 10, 64)
		if err != nil {
			return respValue{}, fmt.Errorf("redis: invalid integer %q: %w", rest, err)
		}
		return respValue{kind: respInteger, num: n}, nil

	case respBulkString:
		length, err := strconv.Atoi(rest)
		if err != nil {
			return respValue{}, fmt.Errorf("redis: invalid bulk length %q: %w", rest, err)
		}
		if length < 0 {
			return respValue{kind: respBulkString, null: true}, nil
		}
		buf := make([]byte, length+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return respValue{}, err
		}
		if buf[length] != '\r' || buf[length+1] != '\n' {
			return respValue{}, errors.New("redis: invalid bulk string CRLF terminator")
		}
		return respValue{kind: respBulkString, bytes: buf[:length]}, nil

	case respArray:
		count, err := strconv.Atoi(rest)
		if err != nil {
			return respValue{}, fmt.Errorf("redis: invalid array length %q: %w", rest, err)
		}
		if count < 0 {
			return respValue{kind: respArray, null: true}, nil
		}
		items := make([]respValue, count)
		for i := 0; i < count; i++ {
			val, err := readRESPValue(r)
			if err != nil {
				// Preserve nested Redis errors if encountered inside multi-bulk responses.
				var rErr RedisError
				if !errors.As(err, &rErr) {
					return respValue{}, err
				}
			}
			items[i] = val
		}
		return respValue{kind: respArray, array: items}, nil

	default:
		return respValue{}, fmt.Errorf("redis: unsupported RESP prefix %q", string(kind))
	}
}

func readRESPLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if !bytes.HasSuffix(line, []byte("\r\n")) {
		return nil, errors.New("redis: malformed RESP line missing CRLF")
	}
	return line[:len(line)-2], nil
}
